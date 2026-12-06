from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from reconciliation import _publish, reconcile, run

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (SparkSession.builder.master("local[2]").appName("stage1-tests")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_loans_cli_contract_and_publication(spark, tmp_path):
    target = run(spark, EXAMPLES / "loans.yaml", output=str(tmp_path), run_id="demo")
    rows = spark.read.parquet(target + "/recon_rows")
    assert rows.columns == ["contract_key", "presence_status", "comparison_status", "mismatch_count"]
    assert {tuple(row) for row in rows.collect()} == {
        ("L001", "BOTH", "EQUAL", 0), ("L002", "BOTH", "DIFFERENT", 2),
        ("L003", "LEFT_ONLY", "NOT_APPLICABLE", None), ("L004", "RIGHT_ONLY", "NOT_APPLICABLE", None),
        ("L005", "BOTH", "EQUAL", 0),
    }
    details = spark.read.parquet(target + "/recon_attributes")
    assert {tuple(row) for row in details.collect()} == {
        ("L002", "balance", "200.00", "210.00", "DIFFERENT"),
        ("L002", "status", "ACTIVE", "CLOSED", "DIFFERENT"),
    }
    with pytest.raises(FileExistsError):
        run(spark, EXAMPLES / "loans.yaml", output=str(tmp_path), run_id="demo")
    assert not list(tmp_path.glob(".stage-*"))


def test_composite_keys_typed_equality_and_all_mode(spark):
    left = spark.sql("""SELECT * FROM VALUES
      (1,'a',-0.0D,NULL,'L'), (1,'b',2.0D,7,'L'), (2,'c',NULL,NULL,'L')
      AS t(id, part, amount, nullable_col, region)""")
    right = spark.sql("""SELECT * FROM VALUES
      (1,'a',0.0D,5,'R'), (1,'b',2.0D,NULL,'R'), (3,'c',NULL,NULL,'R')
      AS t(id, part, amount, nullable_col, region)""")
    with reconcile(spark, left, right, ["id", "part"], exclude=["region"],
                   context_columns=["region"], report_mode="all") as reports:
        rows = {(r.id, r.part): r for r in reports.rows.collect()}
        assert len(rows) == 4
        assert rows[(1, "a")].mismatch_count == rows[(1, "b")].mismatch_count == 1
        assert rows[(2, "c")].presence_status == "LEFT_ONLY"
        assert rows[(3, "c")].presence_status == "RIGHT_ONLY"
        assert rows[(2, "c")].right_context is None
        details = {(r.part, r.attribute_name): r for r in reports.attributes.collect()}
        assert len(details) == 4
        assert details[("a", "amount")].status == "EQUAL"
        assert details[("a", "nullable_col")].left_value is None
        assert details[("b", "nullable_col")].right_value is None
        assert details[("a", "nullable_col")].right_context.region == "R"


@pytest.mark.parametrize("side", ["left", "right"])
@pytest.mark.parametrize("values,error", [
    ("(1,'a',0),(1,'a',1)", "duplicate key"),
    ("(1,CAST(NULL AS STRING),0)", "NULL key component"),
])
def test_bad_keys_stop_before_join(spark, side, values, error):
    good = spark.sql("SELECT 1 AS id, 'a' AS part, 9 AS v")
    bad = spark.sql(f"SELECT * FROM VALUES {values} AS t(id,part,v)")
    left, right = (bad, good) if side == "left" else (good, bad)
    with pytest.raises(ValueError, match=f"{side}: {error}"):
        with reconcile(spark, left, right, ["id", "part"]):
            pytest.fail("invalid inputs produced reports")


def test_schema_checks_and_explicit_selection(spark):
    left = spark.sql("SELECT 1 AS id, 42 AS common, 'extra' AS extra")
    right = spark.sql("SELECT 1 AS id, 42 AS common")
    cases = [(left, right, {}, "attribute sets differ"),
             (left, right, {"attributes": ["absent"]}, "Missing comparison column"),
             (left, right.selectExpr("CAST(id AS BIGINT) AS id", "common"), {"attributes": ["common"]}, "Type mismatch for id"),
             (left, right.selectExpr("id", "CAST(common AS STRING) AS common"), {"attributes": ["common"]}, "Type mismatch for common")]
    for a, b, options, error in cases:
        with pytest.raises(ValueError, match=error):
            with reconcile(spark, a, b, ["id"], **options):
                pytest.fail("invalid schema produced reports")
    with reconcile(spark, left, right, ["id"], attributes=["common"]) as reports:
        assert reports.rows.first().comparison_status == "EQUAL"
        assert reports.attributes.count() == 0


def test_empty_sides_and_keys_only(spark):
    left = spark.sql("SELECT 1 AS id")
    empty = left.limit(0)
    for a, b, status in [(empty, empty, None), (empty, left, "RIGHT_ONLY"), (left, left, "BOTH")]:
        with reconcile(spark, a, b, ["id"]) as reports:
            assert [r.presence_status for r in reports.rows.collect()] == ([status] if status else [])
            assert reports.attributes.count() == 0


def test_names_and_native_nulls(spark):
    left = spark.sql("SELECT 1 AS id, CAST(NULL AS STRING) AS val").toDF("a.b", "fee's")
    right = spark.sql("SELECT 1 AS id, 'NULL' AS val").toDF("a.b", "fee's")
    with reconcile(spark, left, right, ["a.b"]) as reports:
        assert tuple(reports.attributes.first()) == (1, "fee's", None, "NULL", "DIFFERENT")


def test_table_and_view_sources(spark, tmp_path):
    spark.sql("CREATE TABLE stage1_source USING parquet AS SELECT 10 AS id, 5 AS balance")
    spark.sql("CREATE TEMP VIEW stage1_view AS SELECT 10 AS id, 7 AS balance")
    try:
        config = tmp_path / "tables.yaml"
        config.write_text("""version: 1
reconciliation:
  left: {type: table, name: stage1_source}
  right: {type: view, name: stage1_view}
  keys: [id]
""")
        target = run(spark, config, output=str(tmp_path / "out"))
        assert tuple(spark.read.parquet(target + "/recon_attributes").first()) == (10, "balance", "5", "7", "DIFFERENT")
    finally:
        spark.sql("DROP VIEW stage1_view")
        spark.sql("DROP TABLE stage1_source")


def test_partial_run_is_not_published(spark, tmp_path):
    from reconciliation import Reports

    frame = spark.sql("SELECT 1 AS id")
    broken = spark.sql("SELECT raise_error('fixture') AS bad").selectExpr("CAST(bad AS STRING) AS value")
    with pytest.raises(Exception, match="fixture"):
        _publish(spark, Reports(frame, broken), str(tmp_path), "retry")
    assert list(tmp_path.iterdir()) == []
    assert _publish(spark, Reports(frame, frame), str(tmp_path), "retry").endswith("run_id=retry")
