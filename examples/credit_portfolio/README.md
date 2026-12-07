# Credit portfolio parallel run

What happens when a legacy lending platform and its replacement publish the same Hive schema but disagree on a contract? This synthetic portfolio can be compared twice. Structure Comparator reads table declarations, partition keys and Parquet footers. Data Reconciliation compares the same business records and reports differences down to the fourth decimal place.

The demo represents a run on **December 7, 2026**. Both snapshot tables retain one partition, **`report_dt = '2026-12-06'`** (T−1). Each side holds six contracts, including one closed loan. Five contracts exist in both systems. Production has one additional contract and shadow has one of its own.

![Logical model of loan contracts, accounts, operations, overdue episodes, restructurings and collateral](model.svg)

[Download the article diagram as PNG](model.png) · [Scalable SVG](model.svg)

## Load the portfolio

Run the following commands from the **repository root**, using an empty demo Hive catalog and warehouse. The scripts use the literal database names `cred_port_lp` and `cred_port_lp_shadow`. Database and table creation require unused names. Run the inserts once per fresh fixture.

```bash
DEMO=examples/credit_portfolio
spark-sql -f "$DEMO/01_create.hql" &&
spark-sql -f "$DEMO/02_seed.hql" &&
spark-sql -f "$DEMO/03_business_views.hql"
```

[Table definitions](01_create.hql) · [Synthetic inserts for both tracks](02_seed.hql) · [Lookup resolution views](03_business_views.hql) · [Three SQL queries for the article](04_article_queries.hql)

### Tables and keys

The DDL creates ten Parquet tables in each database. The listed keys describe business grain. The YAML jobs check key uniqueness and NULL components at runtime. The two dictionaries use local IDs as primary keys and share a unique business code across systems.

| Table | Grain and time semantics |
| --- | --- |
| `t_agr_cred` | One loan per `(agr_cred_id, report_dt)`. Closed loan `41000005` remains in the portfolio with zero balance. |
| `t_agr_cred_acc` | One balance per `(agr_cred_id, acc_num, acc_type_code, report_dt)`. Account numbers have 20 digits. In each track, the on-balance accounts sum to `total_bal_amt` and the LIMIT accounts sum to `total_offbal_amt`. |
| `t_fact_oper` | Posted leg per `(agr_cred_id, oper_id, acc_type_code, inc_flag)`. Event `530001` decreases principal and increases past-due principal. The example contains selected events from the history. |
| `t_plan_oper` | Scheduled leg version per `(agr_cred_id, plan_oper_id, acc_type_code, inc_flag, start_dt)`. The September restructuring changes the date and amount of an existing installment. |
| `t_agr_cred_overdue` | Episode per `(agr_cred_id, agr_cred_ovr_type_code, agr_cred_ovr_start_dt)`. The type code is STRING. One loan has two disjoint episodes and an open episode on another loan has a NULL end. |
| `t_agr_cred_restruct` | Event per `(agr_cred_id, restruct_dt)`. Shadow has an extra restructuring on a loan that exists in both tracks. |
| `t_agr_collat` | Collateral agreement version per `(agr_collat_id, start_dt)`. A new valuation changes agreement `81000001` from 500 to 600. |
| `t_agr_cred_x_agr_collat` | Allocation version per `(agr_cred_id, agr_collat_id, start_dt)`. One loan has two collateral agreements. One collateral agreement covers two loans. For each collateral version, its allocations sum to its valuation. |
| `t_xref_agr_prod` | Loan product per `agr_cred_prod_id`. The comparison key is `agr_prod_code`. |
| `t_xref_oper_type` | Operation type per `oper_type_id`. The comparison key is `oper_type_code`. |

The three SCD2 tables use half-open intervals `[start_dt, end_dt)` and `9999-12-31 00:00:00` for the current version. Their YAML jobs compare the complete history. For a point-in-time join, select the version satisfying `start_dt <= instant AND instant < end_dt`. The snapshot pair joins on both loan ID and report date.

### What changes in shadow

All local product and operation-type IDs are numeric strings in production and UUID strings in shadow. Common loan and collateral agreements keep their legacy numeric-string IDs throughout the model. The shadow-only loan has ID `ca310007-92e7-48cc-8bea-000000000007` and its shadow-only collateral has ID `da810004-6872-4893-9eb3-000000000004`.

The business views resolve the two lookup FKs to stable codes before comparing the loan, posted-operation and scheduled-operation tables. A left join preserves the source row. An unresolved non-NULL FK appears as `UNMAPPED:<source ID>`. The dictionary jobs compare names by business code and preserve case, so `Term loan` and `term loan` produce a difference.

| Loan ID | Production balance | Shadow balance | Shadow − production | Business product |
| --- | ---: | ---: | ---: | --- |
| 41000001 | 1000.0000 | 1000.1000 | 0.1000 | TERM_LOAN on both sides |
| 41000002 | 2000.0000 | 2000.0100 | 0.0100 | CREDIT_LINE on both sides |
| 41000003 | 300.0000 | 300.0010 | 0.0010 | TERM_LOAN on both sides |
| 41000004 | 400.0000 | 400.0001 | 0.0001 | TERM_LOAN → CREDIT_LINE |

Contract `41000005` illustrates a pure ID remapping. The raw comparison flags its product FK. Resolving both FKs to `TERM_LOAN` yields an equal row. Contract `41000004` still has a product discrepancy after lookup resolution.

## Reproduce the comparisons

**Schema check.** Build the comparator JAR with `(cd structure_comparator && sbt package)`. With the repository's Spark 3.5.6 / Scala 2.12 build, run the following command. All ten master pairs should pass all three checks.

```bash
JAR=structure_comparator/target/scala-2.12/structure_comparator_2.12-1.2.0.jar
spark-submit --class StructureComparator "$JAR" --strict --pairs-file "$DEMO/pairs.tsv"
```

**Data check.** Install the [Data Reconciliation](../../data_reconciliation/README.md) driver dependencies. Run the same snapshot first with raw IDs and then with business codes. Each command publishes a row report and an attribute report under its own run ID.

```bash
for job in t_agr_cred_raw t_agr_cred; do
  spark-submit data_reconciliation/reconciliation.py \
    --config "$DEMO/reconciliation/$job.yaml" --run-id "$job" --output ./portfolio-results || exit 1
done
```

Use a shared HDFS output path on a cluster. The commands above use driver-local input files. For YARN cluster deploy mode, ship the YAML or TSV using `--files` and pass its localized basename. To run another table, use its exact [YAML filename](reconciliation/). The snapshot jobs bind the string parameter `as_of` to the partition value. All monetary comparisons use the stored decimal precision.

### Expected data reports

Each of the first four numeric columns counts business keys. The final column counts differing attributes on matched keys. One-sided keys appear only in the row report.

| Comparison | Both equal | Both different | Production only | Shadow only | Differing attributes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Loans, raw FKs | 0 | 5 | 1 | 1 | 9 |
| Loans, business codes | 1 | 4 | 1 | 1 | 5 |
| Account balances | 3 | 4 | 1 | 1 | 4 |
| Posted operations | 4 | 0 | 1 | 1 | 0 |
| Scheduled operation versions | 2 | 1 | 1 | 1 | 1 |
| Overdue episodes | 2 | 1 | 0 | 0 | 1 |
| Restructurings | 1 | 0 | 0 | 1 | 0 |
| Collateral versions | 3 | 0 | 1 | 1 | 0 |
| Allocation versions | 5 | 0 | 1 | 1 | 0 |
| Product names by code | 0 | 2 | 0 | 0 | 2 |
| Operation names by code | 0 | 4 | 0 | 0 | 4 |

For the loan article, the nine raw attribute differences are five local product IDs plus four balances. The five business differences are four balances plus the product reassignment on contract `41000004`. Read the published detail in Spark SQL.

```sql
SELECT agr_cred_id, attribute_name, left_value, right_value
FROM parquet.`./portfolio-results/run_id=t_agr_cred/recon_attributes`
ORDER BY agr_cred_id, attribute_name;
```

## Reproduce the schema defects

[Load the defect fixtures](schema_cases/setup.hql) into the additional database `cred_port_lp_schema_cases`. Set `case_root` to a new dedicated directory on the filesystem visible to Spark. The BIGINT writer and the deliberately incorrect catalog declaration share its `fact_bigint` subdirectory. Read the latter with the schema comparator.

```bash
spark-sql --hivevar case_root="file://$PWD/portfolio-case-files" -f "$DEMO/schema_cases/setup.hql"
spark-submit --class StructureComparator "$JAR" --strict --pairs-file "$DEMO/schema_cases/pairs.tsv"
```

Use an HDFS URI for `case_root` in a distributed run. The [manifest](schema_cases/pairs.tsv) includes one baseline and nine negative cases. Expected strict batch result: **1 PASS, 8 FAIL, 1 ERROR**, with exit code **2**.

| Case | Hive schema | Partition keys | Parquet |
| --- | --- | --- | --- |
| 1. Matching loan table definitions | PASS | PASS | PASS |
| 2. Extra account field `source_system` | FAIL | PASS | FAIL |
| 3. Posted `inc_flag` changes from INT to BIGINT | FAIL | PASS | FAIL |
| 4. Account balance changes from DECIMAL(18,4) to DECIMAL(20,2) | FAIL | PASS | FAIL |
| 5. Restructuring type and program exchange positions | FAIL | PASS | FAIL |
| 6. Synthetic rating steps change from ARRAY&lt;INT&gt; to ARRAY&lt;STRING&gt; | FAIL | PASS | FAIL |
| 7. Account partition `report_dt` is renamed | PASS | FAIL | PASS |
| 8. Two synthetic account partitions exchange positions | PASS | FAIL | PASS |
| 9. Both catalogs declare INT, the shadow file contains INT64 | PASS | PASS | FAIL |
| 10. Missing comparison table | ERROR | ERROR | ERROR |
