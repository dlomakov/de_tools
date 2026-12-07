# Structure Comparator

Compare production and shadow Hive tables before switching a credit portfolio pipeline to the new platform. Each table pair gets three results.

| Check | What it compares |
| --- | --- |
| Hive schema | Data column names, order, Spark types, decimal precision and scale, nested fields and nullability |
| Partition columns | Partition key names, types and order |
| Parquet schema | Physical types, order and logical annotations in file footers, including differences between files within one table |

## Load the credit portfolio sample

Run from `structure_comparator/`. The sample creates its own production and shadow tables in `cred_port_lp_schema` and `cred_port_lp_shadow_schema`. The suffix lets these tables coexist with the data reconciliation sample in one Hive metastore. Choose unused demo databases and a new directory for the two tables that share Parquet files.

[Portfolio model](samples/model.svg) · [PNG](samples/model.png) · [DDL](samples/01_create.hql) · [Inserts](samples/02_seed.hql) · [Table pairs](samples/pairs.tsv)

```bash
spark-sql --hivevar case_root="file://$PWD/schema-case-files" -f samples/01_create.hql &&
spark-sql -f samples/02_seed.hql
```

For YARN, set `case_root` to an HDFS URI accessible to the driver and executors.

## Build and run

The default build targets Spark 3.5.6 and Scala 2.12.18. Spark supplies the runtime dependencies.

```bash
sbt clean test package
JAR=target/scala-2.12/structure_comparator_2.12-1.2.0.jar
spark-submit --class StructureComparator "$JAR" --strict --pairs-file samples/pairs.tsv
```

For a single pair, replace `--pairs-file samples/pairs.tsv` with the two qualified table names. For a batch, supply two tab-separated names per line. In YARN cluster mode, ship the manifest using `--files samples/pairs.tsv` and pass `--pairs-file pairs.tsv` to the application.

| CLI option | Behavior |
| --- | --- |
| `--strict` or `--fail-on-diff` | Exit 0 on PASS, 1 on FAIL and 2 on ERROR. In report-only mode a completed comparison with differences exits 0. |
| `--catalog-only` | Check the Hive schema and partition columns. The Parquet line reports SKIPPED. |
| `--help` | Print usage. |

## Expected results

The manifest covers all eight portfolio tables, plus two variations on their fields to exercise array element types and partition order. The DDL also creates both dictionaries. The strict batch returns **1 PASS, 8 FAIL and 1 ERROR** and exits with code **2**.

| Table | Deliberate change in shadow | Hive | Partitions | Parquet |
| --- | --- | --- | --- | --- |
| `t_agr_collat` | Matching collateral schema | PASS | PASS | PASS |
| `t_agr_cred_x_agr_collat` | Extra `collat_offbal_amt` beside the allocated amount | FAIL | PASS | FAIL |
| `t_fact_oper` | `inc_flag` changes from INT to BIGINT | FAIL | PASS | FAIL |
| `t_agr_cred_acc` | `acc_amt` changes from DECIMAL(18,4) to DECIMAL(20,2) | FAIL | PASS | FAIL |
| `t_agr_cred_restruct` | Program and type exchange positions | FAIL | PASS | FAIL |
| `t_fact_oper_array` | In this variation, `inc_flag` changes from ARRAY&lt;INT&gt; to ARRAY&lt;STRING&gt; | FAIL | PASS | FAIL |
| `t_agr_cred` | Partition `report_dt` is renamed to `snapshot_dt` | PASS | FAIL | PASS |
| `t_agr_cred_acc_part_order` | The two partition columns `report_dt` and `acc_type_code` exchange positions | PASS | FAIL | PASS |
| `t_plan_oper` | Both catalogs declare `inc_flag INT`. Shadow files contain INT64. | PASS | PASS | FAIL |
| `t_agr_cred_overdue` | Shadow table is missing | ERROR | ERROR | ERROR |

For the physical-only case, the inserts write through `t_plan_oper_bigint_files`. The shadow catalog entry for `t_plan_oper` points to those same files. Inspect both catalog checks and the footer check in one run.

## Jupyter or spark-shell

Load the [Scala object](src/main/scala/StructureComparator.scala) in the session or put the JAR on the classpath. The integer-returning overload accepts the caller's Spark session.

```scala
val code = StructureComparator.main(
  "cred_port_lp_schema.t_plan_oper",
  "cred_port_lp_shadow_schema.t_plan_oper",
  Some(spark)
)
```

This pair returns 1. For a batch, pass a `Seq[(String, String)]` and `Some(spark)`. With no supplied session the comparator reuses an active or default session, or creates one and stops it after the run. The two-argument CLI-style entry point is also available as `StructureComparator.main(Array("cred_port_lp_schema.t_plan_oper", "cred_port_lp_shadow_schema.t_plan_oper"))`.
