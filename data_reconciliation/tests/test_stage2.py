from datetime import date

import pytest
import yaml

from reconciliation import _cli_parameters, load_config, run

BASE = {
    "left": {"type": "view", "name": "left_snapshot"},
    "right": {"type": "view", "name": "right_snapshot"},
    "keys": ["id"],
}


def config(tmp_path, **options):
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump({"version": 1, "reconciliation": {**BASE, **options}}))
    return path


@pytest.mark.parametrize(("option", "value", "error"), [
    ("left", {"type": "table", "file": "a.sql"}, "Missing reconciliation.left"),
    ("right", {"type": "sql", "file": "a.sql", "name": "t"}, "Unsupported reconciliation.right"),
    ("keys", [], "at least one key"),
    ("keys", ["id", "id"], "Duplicate names"),
    ("keys", "id", "list"),
    ("context_columns", [4], "context_columns"),
    ("attributes", {"mode": "explicit"}, "attributes.mode"),
    ("attributes", {"mode": "explicit", "include": ["id"]}, "include cannot contain keys"),
    ("attributes", {"mode": "explicit", "include": [], "exclude": []}, "attributes.mode"),
    ("attributes", {"mode": "auto", "include": []}, "attributes.mode"),
    ("validation", {"duplicate_keys": "warn"}, "validation.duplicate_keys"),
    ("validation", {"null_keys": "allow"}, "validation.null_keys"),
    ("validation", {"schema_mismatch": False}, "validation.schema_mismatch"),
    ("validation", {"unique_keys": "fail"}, "unique_keys"),
    ("parameters", {"bad-name": "x"}, "Invalid parameter name"),
    ("parameters", {"value": [1]}, "scalar"),
    ("output", {"report_mode": "summary"}, "output.report_mode"),
    ("output", {"path": " "}, "output.path"),
    ("output", {"destination": "/tmp"}, "Unsupported reconciliation.output"),
])
def test_config_errors_without_spark(tmp_path, option, value, error):
    with pytest.raises(ValueError, match=error):
        load_config(config(tmp_path, **{option: value}))


@pytest.mark.parametrize(("document", "error"), [
    ("version: true\nreconciliation: {}", "integer config version"),
    ("version: 1.0\nreconciliation: {}", "integer config version"),
    ("version: 1\nversion: 1", "Duplicate YAML key 'version' on line 2"),
    ("version: 1\nreconciliation:\n  keys: [id]\n  keys: [id, branch]", "Duplicate YAML key 'keys' on line 4"),
    ("version: 1\nreconciliation: {keys: [id]}", "Missing reconciliation options"),
    ("version: 1\nreconciliation: [", "config.yaml"),
])
def test_yaml_diagnostics(tmp_path, document, error):
    path = tmp_path / "config.yaml"
    path.write_text(document)
    with pytest.raises(ValueError, match=error):
        load_config(path)


def test_cli_scalar_overrides():
    assert _cli_parameters(["as_of=2025-03-31", "code='001'", "active=true", "note='a=b'"]) == {
        "as_of": date(2025, 3, 31), "code": "001", "active": True, "note": "a=b"}
    for args in (["id=1", "id=2"], ["id"], ["id=[1, 2]"]):
        with pytest.raises(ValueError):
            _cli_parameters(args)


def test_parameterized_snapshot_and_dry_run(spark, portfolio_samples, tmp_path):
    sample = portfolio_samples / "configs" / "t_agr_cred.yaml"
    preview = run(spark, sample, dry_run=True, output=str(tmp_path))
    assert "FULL OUTER JOIN" in preview and "stack(10," in preview and "<=>" in preview
    assert "-- k0 = `agr_cred_id`" in preview and "-- k1 = `report_dt`" in preview
    assert list(tmp_path.iterdir()) == []

    # Bind the same absent partition in a SQL source and a view filter.
    cfg = load_config(sample)
    cfg["left"] = {"type": "sql", "file": "snapshot.sql"}
    (tmp_path / "snapshot.sql").write_text(
        "SELECT * FROM cred_port_lp.v_agr_cred_business WHERE report_dt = :as_of")
    target = run(spark, config(tmp_path, **cfg), run_id="earlier", output=str(tmp_path),
                 parameters={"as_of": "2026-11-29"})
    assert spark.read.parquet(target + "/recon_rows").count() == 0
    assert spark.read.parquet(target + "/recon_attributes").count() == 0


def test_composite_key_diagnostics_from_both_sources(spark, tmp_path):
    (tmp_path / "left.sql").write_text("SELECT * FROM VALUES (1,'A'),(1,'A'),(1,'B') AS t(id,branch)")
    (tmp_path / "right.sql").write_text("SELECT 1 AS id, CAST(NULL AS STRING) AS branch")
    cfg = config(tmp_path, keys=["id", "branch"], left={"type": "sql", "file": "left.sql"},
                 right={"type": "sql", "file": "right.sql"})
    for dry_run in (True, False):
        with pytest.raises(ValueError) as err:
            run(spark, cfg, dry_run=dry_run, output=str(tmp_path / "out"))
        assert "left: duplicate key (id=1, branch='A'), occurrences=2" in str(err.value)
        assert "right: NULL key component (id=1, branch=None), occurrences=1" in str(err.value)
        assert not (tmp_path / "out").exists()


def test_dynamic_composite_plan_and_literal_binding(spark, tmp_path):
    spec = {"type": "view", "name": "stage2_filtered", "filter": "tag = :tag AND '{2}' = '{2}'"}
    spark.sql("""CREATE OR REPLACE TEMP VIEW stage2_filtered AS
                 SELECT * FROM VALUES (1,1,'{A}',3), (1,2,'other',5), (1,1,'other',9)
                 AS t(id, branch, tag, v)""")
    try:
        # The quoted name is a data value. It selects zero rows and never changes the predicate.
        cfg = config(tmp_path, left=spec, right=spec, keys=["id", "branch"], parameters={"tag": "{A}"},
                     attributes={"mode": "auto", "exclude": ["tag"]})
        preview = run(spark, cfg, dry_run=True)
        assert "l.k0 = r.k0 AND l.k1 = r.k1" in preview and "stack(1," in preview
        target = run(spark, cfg, output=str(tmp_path / "bound"), parameters={"tag": "O'Brien"})
        assert spark.read.parquet(target + "/recon_rows").count() == 0
    finally:
        spark.catalog.dropTempView("stage2_filtered")


def test_dry_run_source_and_schema_failures(spark, tmp_path):
    path = tmp_path / "a.sql"
    path.write_text("SELECT 1 AS id, CAST(20 AS DECIMAL(18,2)) AS amount")
    spec = {"type": "sql", "file": "a.sql"}
    right = {"type": "sql", "file": "b.sql"}
    cfg = config(tmp_path, left=spec, right=right)
    with pytest.raises(ValueError, match="right source 'b.sql'"):
        run(spark, cfg, dry_run=True)
    (tmp_path / "b.sql").write_text("SELECT 1 AS id, CAST(20 AS DECIMAL(20,4)) AS amount")
    with pytest.raises(ValueError, match=r"Type mismatch for amount: decimal\(18,2\) vs decimal\(20,4\)"):
        run(spark, cfg, dry_run=True)
    path.write_text("SELECT :missing AS id")
    with pytest.raises(ValueError, match="left source 'a.sql'"):
        run(spark, cfg, dry_run=True)
    with pytest.raises(ValueError, match="Undeclared parameter"):
        run(spark, cfg, parameters={"undeclared": 5}, dry_run=True)


def test_dry_run_rejects_source_commands(spark, tmp_path):
    # A query file may only produce a relation, even during preview.
    path = tmp_path / "command.sql"
    path.write_text("CREATE TEMP VIEW stage2_side_effect AS SELECT 1 AS id")
    spec = {"type": "sql", "file": path.name}
    with pytest.raises(ValueError, match="left source 'command.sql'"):
        run(spark, config(tmp_path, left=spec, right=spec), dry_run=True)
    assert not spark.catalog.tableExists("stage2_side_effect")


def test_yaml_source_aliases_and_overrides(tmp_path):
    path = tmp_path / "sources.yaml"
    path.write_text("""version: 1
reconciliation:
  left: &source {type: table, name: cred_port_lp.t_agr_cred}
  right: {<<: *source, name: cred_port_lp_shadow.t_agr_cred}
  keys: [id]
""")
    cfg = load_config(path)
    assert cfg["right"] == {"type": "table", "name": "cred_port_lp_shadow.t_agr_cred"}


def test_key_samples_are_bounded(spark, tmp_path):
    (tmp_path / "left.sql").write_text("SELECT id % 8 AS id FROM range(16)")
    (tmp_path / "right.sql").write_text("SELECT id FROM range(8)")
    cfg = config(tmp_path, left={"type": "sql", "file": "left.sql"}, right={"type": "sql", "file": "right.sql"})
    with pytest.raises(ValueError) as err:
        run(spark, cfg, dry_run=True)
    lines = str(err.value).splitlines()
    assert lines == [f"left: duplicate key (id={i}), occurrences=2" for i in range(5)]


def test_invalid_run_id_fails_before_loading_sources(tmp_path):
    with pytest.raises(ValueError, match="run_id must"):
        run(None, config(tmp_path), output=str(tmp_path), run_id="../bad")


def test_dry_run_skips_advertised_join_and_stack(spark, tmp_path, monkeypatch):
    cfg = config(tmp_path, left={"type": "sql", "file": "snapshot.sql"},
                 right={"type": "sql", "file": "snapshot.sql"})
    (tmp_path / "snapshot.sql").write_text("SELECT 1 AS id, 'ok' AS status")
    executed = []
    sql = spark.sql

    def record(statement, *args, **kwargs):
        executed.append(statement.upper())
        return sql(statement, *args, **kwargs)

    monkeypatch.setattr(spark, "sql", record)
    preview = run(spark, cfg, dry_run=True).upper()
    assert "FULL OUTER JOIN" in preview and "STACK(" in preview
    assert sum("GROUP BY" in stmt for stmt in executed) == 2
    assert all("FULL OUTER JOIN" not in stmt and "STACK(" not in stmt for stmt in executed)


@pytest.mark.parametrize("job, expected", [
    ("t_agr_cred_raw", (4, 4, 0, 2, 8)),
    ("t_agr_cred_acc", (15, 4, 0, 6, 4)),
    ("t_fact_oper", (61, 0, 70, 98, 0)),
    ("t_fact_oper_daily", (121, 4, 0, 28, 4)),
    ("t_plan_oper", (101, 4, 0, 23, 4)),
    ("t_agr_cred_overdue", (4, 0, 0, 4, 0)),
    ("t_agr_cred_restruct", (1, 0, 0, 1, 0)),
    ("t_agr_collat", (6, 0, 0, 1, 0)),
    ("t_agr_cred_x_agr_collat", (9, 0, 0, 1, 0)),
    ("t_xref_agr_prod", (0, 2, 1, 0, 2)),
    ("t_xref_oper_type", (1, 4, 0, 0, 4)),
])
def test_portfolio_reports(spark, portfolio_samples, tmp_path, job, expected):
    target = run(spark, portfolio_samples / "configs" / f"{job}.yaml", output=str(tmp_path))
    rows = spark.read.parquet(target + "/recon_rows").collect()
    fields = spark.read.parquet(target + "/recon_attributes").count()
    assert (
        sum(r.comparison_status == "EQUAL" for r in rows),
        sum(r.comparison_status == "DIFFERENT" for r in rows),
        sum(r.presence_status == "LEFT_ONLY" for r in rows),
        sum(r.presence_status == "RIGHT_ONLY" for r in rows),
        fields,
    ) == expected
    assert sum(r.mismatch_count or 0 for r in rows) == fields


@pytest.mark.parametrize("db", ["cred_port_lp", "cred_port_lp_shadow"])
def test_account_movements_and_repayment_schedule(spark, portfolio_samples, db):
    # Posted operations identify an account type, not an individual account number.
    assert not spark.sql(f"""
        WITH movements AS (
            SELECT agr_cred_id, src_sys_id, acc_type_code,
                   SUM(IF(inc_flag = 1, oper_amt, -oper_amt)) AS net
            FROM {db}.t_fact_oper
            GROUP BY agr_cred_id, src_sys_id, acc_type_code
        ), balances AS (
            SELECT agr_cred_id, src_sys_id, acc_type_code, SUM(acc_amt) AS balance
            FROM {db}.t_agr_cred_acc WHERE report_dt = '2026-11-30'
            GROUP BY agr_cred_id, src_sys_id, acc_type_code
        )
        SELECT * FROM movements FULL OUTER JOIN balances USING (agr_cred_id, src_sys_id, acc_type_code)
        WHERE NOT (net <=> balance)
    """).collect()

    # EXCEPT ALL preserves repeated payments. Missed and future installments can remain unpaid.
    assert not spark.sql(f"""
        SELECT agr_cred_id, src_sys_id, acc_type_code, inc_flag, oper_dttm, oper_amt
        FROM {db}.v_fact_oper_business WHERE oper_type_code = 'REPAY'
        EXCEPT ALL
        SELECT agr_cred_id, src_sys_id, acc_type_code, inc_flag, plan_oper_dttm, plan_oper_amt
        FROM {db}.v_plan_oper_business
        WHERE oper_type_code = 'REPAY' AND start_dt <= plan_oper_dttm AND plan_oper_dttm < end_dt
    """).collect()
