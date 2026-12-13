# Data Reconciliation

Compare two Spark tables, views or SQL queries by business key. The row report shows which records exist on each side. The attribute report identifies changed fields and shows both values.

[Credit portfolio model](samples/model.png) · [DDL](samples/01_create.hql) · [Data](samples/02_seed.hql) · [Business views](samples/03_business_views.hql) · [Queries](samples/04_sample_queries.hql) · [YAML jobs](samples/configs/)

## Run the sample

Use Spark 3.5.x with Hive support, Java 17 and Python 3.10+. Start in `data_reconciliation/` with an empty test catalog. Structure Comparator uses the same database names with different schemas. Keep the samples in separate catalogs. Use the same session time zone for loading and comparing timestamps.

```bash
python -m pip install -e '.[test]'
spark-sql -f samples/01_create.hql &&
spark-sql -f samples/02_seed.hql &&
spark-sql -f samples/03_business_views.hql
```

Run the inserts once. The sample contains 291 production rows and 364 shadow rows across ten tables per database. The snapshot date is `2026-11-30`.

```bash
spark-submit reconciliation.py --config samples/configs/t_agr_cred_raw.yaml --output ./recon-output --run-id raw
spark-submit reconciliation.py --config samples/configs/t_agr_cred.yaml --output ./recon-output --run-id business
```

The first job finds eight field differences across four common loans. The second resolves product IDs to business codes. Four balance differences remain. Two additional loans appear only in shadow.

## How to read a comparison

| Level | What to check | Sample |
| --- | --- | --- |
| Input validation | Selected columns and types must agree. Each key must be unique and contain no NULLs. | Loan key `(agr_cred_id, report_dt)` |
| Key presence | A full outer join classifies keys as `BOTH`, `LEFT_ONLY` or `RIGHT_ONLY`. | Eight common loans and two shadow-only loans |
| Row equality | Spark compares matched values with `<=>` on their original types. Two NULLs compare equal. | Four equal loans and four with changed balances |
| Field differences | `STACK` produces one row per reported attribute. Only display values are cast to strings. | Four changed `total_bal_amt` values |
| Business comparison | Views resolve local IDs or group events at a shared level of detail. | Product codes and daily operation totals |

Each run writes two Parquet directories under `<output>/run_id=<id>/`. In `recon_rows`, unmatched keys have `comparison_status = 'NOT_APPLICABLE'` and a NULL `mismatch_count`. Only matched keys can produce rows in `recon_attributes`.

```sql
SELECT presence_status, comparison_status, COUNT(*) AS loans
FROM parquet.`./recon-output/run_id=business/recon_rows`
GROUP BY presence_status, comparison_status;

SELECT agr_cred_id, attribute_name, left_value, right_value
FROM parquet.`./recon-output/run_id=business/recon_attributes`
ORDER BY agr_cred_id, attribute_name;
```

## Credit portfolio

### Source selection and keys

Production (`cred_port_lp`) uses source `'1'`. Shadow (`cred_port_lp_shadow`) combines two sources. Its loan snapshot has four fallback loans from source `'1'` and six loans from source `'2'`. The latter include four common loans and two new ones. The seed loads source 2 first, then copies only missing agreements from production. Related account and operation rows follow the selected loan.

- Loan and collateral IDs already reflect `COALESCE(old_id, new_id)`. Common agreements retain numeric strings. New agreements have UUIDs. The sample starts after ID mapping.
- Both snapshots partition by `(report_dt, src_sys_id)`. Overdue periods are unpartitioned. All other tables partition by `src_sys_id`. Portfolio jobs read both shadow partitions and exclude the technical source ID from equality and business keys.
- Shadow dictionaries retain **all** entries from both sources, equivalent to `UNION ALL`. IDs are unique, while codes repeat across sources. The business views join on ID and source. An unresolved ID appears as `UNMAPPED:<id>`.
- Dictionary jobs compare labels by code within one source per side. By default they compare production source 1 with shadow source 2. `OVERDRAFT` exists only in source 1. `Term loan` and `term loan` differ under exact comparison. Selecting shadow source 1 yields three equal products and five equal operation types.

### Amounts and operations

Amounts use exact `DECIMAL(18,4)` equality with no tolerance or rounding. Each difference below appears in the loan balance, the corresponding account, a daily movement and a planned payment.

| Loan ID | Account type | Production balance | Shadow balance | Shadow minus production |
| --- | --- | ---: | ---: | ---: |
| `40000004567890` | INTEREST_DUE | 400.0000 | 400.1000 | 0.1000 |
| `60000006789012` | PRINCIPAL_DUE | 600.0000 | 600.0100 | 0.0100 |
| `70000007890123` | PRINCIPAL_DUE | 1000.0000 | 1000.0010 | 0.0010 |
| `80000008901234` | PRINCIPAL_DUE | 650.0000 | 650.0001 | 0.0001 |

The synthetic ledger includes opening draws, accruals, repayments, limit changes and transfers to overdue principal. An increase has `inc_flag = 1`, a decrease has `0`. Signed movements by loan and account type reproduce the snapshot. `LIMIT` contributes to the off-balance amount. The other accounts contribute to the on-balance amount.

**Operation IDs are local.** The event-key job matches the 61 copied legs. It reports 70 production-only and 98 shadow-only legs. The daily job groups by loan, date, account type, direction and operation code, then compares both count and amount. This leaves four amount differences and 28 shadow-only groups. Equal daily totals can hide offsetting changes to individual events.

### Repayment schedules and collateral

Validity intervals use `start_dt <= t AND t < end_dt`. The open-ended version uses `9999-12-31`. The schedule job compares all versions, including superseded ones. A plan ID identifies an installment within a loan. Principal, interest and commission are separate legs.

The sample reconstructs scheduled payments from actual repayments. A missed installment stays in the schedule even when the ledger records a transfer to overdue debt. Future payoff amounts use outstanding principal and accrued interest at the snapshot. They are illustrative and omit future interest accruals.

| Agreement | Revision | Example |
| --- | --- | --- |
| `TL-2023-0001` | Settlement on 2025-09-09 | P004 moves from missed principal due on 2024-07-07 to settlement of 300.0000 in overdue principal. |
| `CL-2023-0002` | Additional draw on 2024-11-26 | The remaining schedule changes. P006 rises from 50.0000 to 100.0000. |
| `CL-2026-0002` | Rate change on 2026-11-15 | The interest leg of P009 falls from 210.0000 to 200.0000. |

Overdue periods use FIFO and LIFO categories. A NULL end marks an open episode. Collateral history includes a pledge shared between two loans and a loan covered by two guarantees. Active allocations sum to the collateral amount at each version boundary.

## Expected results

Run `spark-sql -f samples/04_sample_queries.hql` to inspect source selection, ID mapping, daily differences and schedule revisions. The table shows default results for each YAML file. Left is production and right is shadow. Field counts exclude unmatched keys.

| Job | Equal | Different | Left only | Right only | Changed fields |
| --- | ---: | ---: | ---: | ---: | ---: |
| `t_agr_cred_raw` | 4 | 4 | 0 | 2 | 8 |
| `t_agr_cred` | 4 | 4 | 0 | 2 | 4 |
| `t_agr_cred_acc` | 15 | 4 | 0 | 6 | 4 |
| `t_fact_oper` | 61 | 0 | 70 | 98 | 0 |
| `t_fact_oper_daily` | 121 | 4 | 0 | 28 | 4 |
| `t_plan_oper` | 101 | 4 | 0 | 23 | 4 |
| `t_agr_cred_overdue` | 4 | 0 | 0 | 4 | 0 |
| `t_agr_cred_restruct` | 1 | 0 | 0 | 1 | 0 |
| `t_agr_collat` | 6 | 0 | 0 | 1 | 0 |
| `t_agr_cred_x_agr_collat` | 9 | 0 | 0 | 1 | 0 |
| `t_xref_agr_prod` | 0 | 2 | 1 | 0 | 2 |
| `t_xref_oper_type` | 1 | 4 | 0 | 0 | 4 |

The fallback rule keeps every production loan in shadow. There is no production-only loan or genuine product reassignment in this snapshot. The [tests](tests/) cover one-sided records, product changes, NULL versus a value, duplicate or incomplete keys, incompatible types and empty inputs separately.

## Parameters

Set `version: 1` at the YAML root. Define these options under `reconciliation`.

| Option | Behavior |
| --- | --- |
| `left`, `right` | Set `type` to `table` or `view` with a qualified `name`, or to `sql` with a query `file` relative to the YAML file. |
| `keys` | Ordered nonempty list of columns. The whole tuple must be unique on each side. Include `start_dt` for version history. |
| `parameters`, source `filter` | Bind named values such as `report_dt = :as_of` in SQL or a filter. Snapshot jobs declare `as_of`. Dictionary jobs declare `shadow_src`. |
| `attributes` | `mode: auto` selects non-key columns with optional `exclude`. `mode: explicit` takes an `include` list. An empty list checks key presence only. |
| `context_columns` | Carry optional typed fields from both sides in both reports. Exclude them separately if they should not affect equality. |
| `validation` | `duplicate_keys`, `null_keys` and `schema_mismatch` support `fail`. A key failure reports up to five offending tuples per side. |
| `output` | Set `path` or pass `--output`. Field detail defaults to `report_mode: differences_only`. Use `all` for every compared field of matched rows. |

Use `--config` to select a job. Each publication needs a fresh `--run-id`, generated automatically if omitted. Repeat `--param` to override declared YAML scalars. Keep the inner quotes for STRING partition values. A date missing on both sides yields empty reports.

```bash
# Validate schemas and keys and print SQL without publishing reports.
spark-submit reconciliation.py --config samples/configs/t_agr_cred.yaml --dry-run --param "as_of='2026-11-30'"

# Compare the copied product dictionary.
spark-submit reconciliation.py --config samples/configs/t_xref_agr_prod.yaml \
  --param "shadow_src='1'" --output ./recon-output --run-id copied-products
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
