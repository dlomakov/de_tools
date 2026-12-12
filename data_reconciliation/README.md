# Data Reconciliation

Compare two Spark datasets by business key. The row report identifies missing and changed records. The attribute report shows which fields differ and their values on each side.

## Load the credit portfolio sample

Run from `data_reconciliation/` with Spark 3.5.x, Java 17 and Python 3.10+. Use a fresh Hive catalog separate from the Structure Comparator sample. Run the inserts once. The sample creates ten Parquet tables in each of `cred_port_lp` and `cred_port_lp_shadow` with identical schemas. Both daily snapshots contain one reporting date, `2026-12-06`.

[Portfolio model (PNG)](samples/model.png) · [DDL](samples/01_create.hql) · [Inserts](samples/02_seed.hql) · [Business views](samples/03_business_views.hql) · [Sample queries](samples/04_sample_queries.hql)

```bash
spark-sql -f samples/01_create.hql &&
spark-sql -f samples/02_seed.hql &&
spark-sql -f samples/03_business_views.hql
```

The two snapshots use `(report_dt, src_sys_id)` as partition columns. Posted and scheduled operations, restructurings, collateral agreements and allocations use `src_sys_id` alone. Overdue episodes and both dictionaries are unpartitioned.

The sample selects source `'1'` in `cred_port_lp` and source `'2'` in `cred_port_lp_shadow`. Each relevant YAML file filters its own source partition and excludes `src_sys_id` from the comparison. The business keys retain `report_dt` for snapshots and `start_dt` for versioned rows.

The two dictionaries map local product and operation IDs to stable business codes. Common loan and collateral IDs retain their numeric-string IDs. Shadow-only agreements use UUIDs. The account snapshot uses 20-digit account numbers. The scheduled operations, collateral agreements and allocations have SCD2 versions with half-open validity intervals.

## Compare loan contracts

Install the driver dependencies with `python -m pip install -e '.[test]'`. Run the same loan snapshot with raw product IDs and with resolved product codes.

```bash
spark-submit reconciliation.py --config samples/configs/t_agr_cred_raw.yaml --output ./recon-output --run-id raw
spark-submit reconciliation.py --config samples/configs/t_agr_cred.yaml --output ./recon-output --run-id business
```

Five loans exist on both sides. One additional loan appears in production and one in shadow. The raw comparison reports nine differing fields across the five matched loans. Resolving product codes leaves five differing fields across four loans.

| Loan ID | Production balance | Shadow balance | Shadow − production | Product after lookup |
| --- | ---: | ---: | ---: | --- |
| 41000001 | 1000.0000 | 1000.1000 | 0.1000 | TERM_LOAN on both sides |
| 41000002 | 2000.0000 | 2000.0100 | 0.0100 | CREDIT_LINE on both sides |
| 41000003 | 300.0000 | 300.0010 | 0.0010 | TERM_LOAN on both sides |
| 41000004 | 400.0000 | 400.0001 | 0.0001 | TERM_LOAN → CREDIT_LINE |

Closed loan `41000005` remains in both snapshots with zero balance. Its raw product IDs differ, but both resolve to TERM_LOAN. The dictionary comparisons preserve case, so `Term loan` and `term loan` are reported as different names for the same product code.

## How to read the reports

The engine rejects mismatched selected types, duplicate business keys and NULL key components before the join. A full outer join on all key columns yields one row per key in `recon_rows`. Spark SQL compares each matched pair with `<=>` on the original types. `STACK` produces the field-level report, `recon_attributes`. Only its display values are cast to strings. Missing rows appear in the row report.

```sql
SELECT agr_cred_id, attribute_name, left_value, right_value
FROM parquet.`./recon-output/run_id=business/recon_attributes`
ORDER BY agr_cred_id, attribute_name;
```

Each row below corresponds to one [sample configuration](samples/configs/). Versioned jobs compare the complete history.

| Config | Matched equal | Matched different | Production only | Shadow only | Differing fields |
| --- | ---: | ---: | ---: | ---: | ---: |
| `t_agr_cred_raw` | 0 | 5 | 1 | 1 | 9 |
| `t_agr_cred` | 1 | 4 | 1 | 1 | 5 |
| `t_agr_cred_acc` | 3 | 4 | 1 | 1 | 4 |
| `t_fact_oper` | 4 | 0 | 1 | 1 | 0 |
| `t_plan_oper` | 2 | 1 | 1 | 1 | 1 |
| `t_agr_cred_overdue` | 2 | 1 | 0 | 0 | 1 |
| `t_agr_cred_restruct` | 1 | 0 | 0 | 1 | 0 |
| `t_agr_collat` | 3 | 0 | 1 | 1 | 0 |
| `t_agr_cred_x_agr_collat` | 5 | 0 | 1 | 1 | 0 |
| `t_xref_agr_prod` | 0 | 2 | 0 | 0 | 2 |
| `t_xref_oper_type` | 0 | 4 | 0 | 0 | 4 |

## Configuration and validation

Use `version: 1` and define the following options under `reconciliation`.

| Option | Behavior |
| --- | --- |
| `left`, `right` | A table or view with a qualified `name`, or a single SELECT/WITH query in a `file` relative to the YAML file. |
| `keys` | Ordered nonempty list of columns. Loans use `[agr_cred_id, report_dt]`. The entire tuple must be unique on each side. |
| `parameters`, source `filter` | Bind named SQL values in a query or a source predicate, such as `report_dt = :as_of`. Repeat `--param name=value` to override declared values. Quote date strings passed to the CLI to preserve the STRING partition type. |
| `attributes` | `mode: auto` compares all non-key columns with optional `exclude`. `mode: explicit` takes an `include` list. An empty include list compares key presence only. |
| `context_columns` | Carry optional typed fields from both sides into the reports. |
| `validation` | `duplicate_keys`, `null_keys` and `schema_mismatch` all default to `fail`. A key failure reports up to five offending tuples per side. |
| `output` | `report_mode` is `differences_only` (default) or `all` for field detail. Set `path` or pass `--output` for a local or HDFS destination. Both reports publish together under a fresh run ID. |

Use `--dry-run` to validate actual schemas and keys and print the generated SQL before publishing reports.

```bash
spark-submit reconciliation.py --config samples/configs/t_agr_cred.yaml --dry-run --param "as_of='2026-12-06'"
```

## Jupyter and YARN

Pass an existing Spark session in Jupyter. The caller retains the session.

```python
from reconciliation import run

path = run(spark, "samples/configs/t_agr_cred.yaml", output="./recon-output", run_id="notebook")
spark.read.parquet(path + "/recon_attributes").orderBy("agr_cred_id", "attribute_name").show(truncate=False)
```

In YARN cluster mode, install PyYAML in the driver environment, ship the configuration and use an HDFS output path.

```bash
spark-submit --master yarn --deploy-mode cluster --files samples/configs/t_agr_cred.yaml \
  reconciliation.py --config t_agr_cred.yaml --output hdfs:///user/me/recon-output
```

Run the test suite from this directory with `python -m pytest -q`.
