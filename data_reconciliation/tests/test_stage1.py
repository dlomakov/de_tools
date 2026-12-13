import pytest

from reconciliation import _publish, reconcile, run


def test_portfolio_contracts_and_publication(spark, portfolio_samples, tmp_path):
    cfg = portfolio_samples / "configs" / "t_agr_cred.yaml"
    target = run(spark, cfg, output=str(tmp_path), run_id="contracts")
    rows = spark.read.parquet(target + "/recon_rows")
    assert rows.columns == ["agr_cred_id", "report_dt", "presence_status", "comparison_status", "mismatch_count"]
    assert {r.report_dt for r in rows.select("report_dt").distinct().collect()} == {"2026-11-30"}
    equal = {"10000001234567", "20000002345678", "30000003456789", "50000005678901"}
    changed = {
        "40000004567890": ("400.0000", "400.1000"),
        "60000006789012": ("600.0000", "600.0100"),
        "70000007890123": ("1000.0000", "1000.0010"),
        "80000008901234": ("650.0000", "650.0001"),
    }
    new = {"aa11bb22-cc33-4d44-ae55-ff666aa777b8", "bb22cc33-dd44-4e55-bf66-aa777bb888c9"}
    assert {(r.agr_cred_id, r.presence_status, r.comparison_status, r.mismatch_count) for r in rows.collect()} == (
        {(k, "BOTH", "EQUAL", 0) for k in equal}
        | {(k, "BOTH", "DIFFERENT", 1) for k in changed}
        | {(k, "RIGHT_ONLY", "NOT_APPLICABLE", None) for k in new}
    )
    details = spark.read.parquet(target + "/recon_attributes")
    assert {(r.agr_cred_id, r.attribute_name, r.left_value, r.right_value) for r in details.collect()} == {
        (k, "total_bal_amt", left, right) for k, (left, right) in changed.items()
    }
    with pytest.raises(FileExistsError):
        run(spark, cfg, output=str(tmp_path), run_id="contracts")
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


def test_business_product_change_and_missing_date(spark, portfolio_samples):
    # Simulate a changed product and a lost closing date without changing the snapshots.
    left = spark.sql("""
        SELECT agr_cred_id, agr_prod_code, agr_cred_close_dt
        FROM cred_port_lp.v_agr_cred_business WHERE agr_cred_id = '10000001234567'
    """)
    right = spark.sql("""
        SELECT agr_cred_id, 'CREDIT_LINE' AS agr_prod_code, CAST(NULL AS TIMESTAMP) AS agr_cred_close_dt
        FROM cred_port_lp_shadow.v_agr_cred_business WHERE agr_cred_id = '10000001234567'
    """)
    with reconcile(spark, left, right, ["agr_cred_id"]) as reports:
        assert {(r.attribute_name, r.right_value) for r in reports.attributes.collect()} == {
            ("agr_prod_code", "CREDIT_LINE"), ("agr_cred_close_dt", None)
        }
