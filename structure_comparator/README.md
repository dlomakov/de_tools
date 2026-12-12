# Structure Comparator

Compare two Hive tables or a list of table pairs in one Spark application. Each pair gets three independent results.

| Check | What it compares |
| --- | --- |
| Hive schema | Data column names, order, Spark types, decimal precision and scale, nested fields and nullability |
| Partition columns | Partition key names, types and order |
| Parquet schema | Physical types, order and logical annotations in file footers, including differences between files within one table |

## Load the credit portfolio sample

Run from `structure_comparator/` in a fresh Hive catalog. Both tools use `cred_port_lp` and `cred_port_lp_shadow`. Use a separate catalog for each sample because this one includes deliberate schema differences. The diagram shows the reference schema.

[Portfolio model (PNG)](samples/model.png) · [DDL](samples/01_create.hql) · [Inserts](samples/02_seed.hql) · [Table pairs](samples/pairs.tsv)

```bash
CASE_ROOT="file://$PWD/schema-case-files"
spark-sql --hivevar case_root="$CASE_ROOT" -f samples/01_create.hql &&
spark-sql --hivevar case_root="$CASE_ROOT" -f samples/02_seed.hql
```

Choose a new directory for `case_root` and use the same path for both commands. For YARN, use an HDFS URI. The seed script writes the planned-operation files directly into the shadow partition to reproduce a physical type mismatch.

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

The manifest compares the eight portfolio tables and two dictionaries once each. The reference schema partitions both daily snapshots by `(report_dt, src_sys_id)`. Source IDs are strings, `'1'` in production and `'2'` in shadow. Partition values can differ while the key definitions match.

| Table | Sample condition | Hive | Partitions | Parquet |
| --- | --- | --- | --- | --- |
| `t_agr_cred` | Matching contract schemas | PASS | PASS | PASS |
| `t_agr_cred_x_agr_collat` | Shadow adds `collat_offbal_amt` beside the allocated amount | FAIL | PASS | FAIL |
| `t_fact_oper` | `inc_flag` changes from INT to BIGINT | FAIL | PASS | FAIL |
| `t_agr_collat` | `collat_offbal_amt` changes from DECIMAL(18,4) to DECIMAL(20,2) | FAIL | PASS | FAIL |
| `t_agr_cred_restruct` | Restructuring program and type exchange positions | FAIL | PASS | FAIL |
| `t_xref_agr_prod` | `allowed_term_months` changes from ARRAY&lt;INT&gt; to ARRAY&lt;STRING&gt; | FAIL | PASS | FAIL |
| `t_xref_oper_type` | Only shadow partitions the operation dictionary by `src_sys_id` | PASS | FAIL | PASS |
| `t_agr_cred_acc` | Shadow reverses the order of `report_dt` and `src_sys_id` | PASS | FAIL | PASS |
| `t_plan_oper` | Both catalogs declare `inc_flag INT`. Shadow files contain INT64. | PASS | PASS | FAIL |
| `t_agr_cred_overdue` | Shadow table is intentionally absent | ERROR | ERROR | ERROR |

The strict batch returns **1 PASS, 8 FAIL and 1 ERROR** and exits with code **2**.

## Jupyter or spark-shell

Load the [Scala object](src/main/scala/StructureComparator.scala) in the session or put the JAR on the classpath. The integer-returning overload accepts the caller's Spark session.

```scala
val code = StructureComparator.main(
  "cred_port_lp.t_plan_oper",
  "cred_port_lp_shadow.t_plan_oper",
  Some(spark)
)
```

This pair returns 1. For a batch, pass a `Seq[(String, String)]` and `Some(spark)`. With no supplied session the comparator reuses an active or default session, or creates one and stops it after the run. The two-argument CLI-style entry point is also available as `StructureComparator.main(Array("cred_port_lp.t_plan_oper", "cred_port_lp_shadow.t_plan_oper"))`.
