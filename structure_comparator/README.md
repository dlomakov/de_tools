# Structure Comparator

Compare two Hive tables or a list of table pairs in one Spark application. Each pair gets three independent results. Use it to detect schema drift between environments, validate target-table contracts before a migration or cutover, and investigate inconsistencies in stored Parquet files. The tool is read-only.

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
sbt clean package
JAR=target/scala-2.12/structure_comparator_2.12-1.2.0.jar
spark-submit --class StructureComparator "$JAR" --strict --pairs-file samples/pairs.tsv
```

For a single pair:

```bash
spark-submit --class StructureComparator "$JAR" --strict \
  cred_port_lp.t_plan_oper cred_port_lp_shadow.t_plan_oper
```

For a batch, supply two tab-separated names per line. In YARN cluster mode, ship the manifest using `--files samples/pairs.tsv` and pass `--pairs-file pairs.tsv` to the application.

| CLI option | Behavior |
| --- | --- |
| `--strict` or `--fail-on-diff` | Exit 0 on PASS, 1 on FAIL and 2 on ERROR. Without either flag, a completed comparison with differences exits 0 (report-only mode). |
| `--catalog-only` | Check the Hive schema and partition columns. The Parquet line reports SKIPPED. |
| `--help` | Print usage. |

Both strict and report-only modes perform the same schema checks, including field and partition-key order. The flags change the exit code, not the comparison rules. Catalog column-name comparison follows `spark.sql.caseSensitive`; physical Parquet field names are compared case-sensitively.

## Validation scenarios and expected results

The manifest compares the eight portfolio tables and two dictionaries once each. The reference schema partitions both daily snapshots by `(report_dt, src_sys_id)`. Source IDs are strings, `'1'` in production and `'2'` in shadow. Partition values can differ while the key definitions match.

| Scenario | Sample table (in both catalogs unless noted) | Hive | Partitions | Parquet | Overall |
| --- | --- | --- | --- | --- | --- |
| Identical schemas | `t_agr_cred`: matching contract schemas | PASS | PASS | PASS | PASS |
| Additional column | `t_agr_cred_x_agr_collat`: shadow adds `collat_offbal_amt` | FAIL | PASS | FAIL | FAIL |
| Different primitive types | `t_fact_oper`: `inc_flag` changes from INT to BIGINT | FAIL | PASS | FAIL | FAIL |
| Different decimal precision and scale | `t_agr_collat`: `collat_offbal_amt` changes from DECIMAL(18,4) to DECIMAL(20,2) | FAIL | PASS | FAIL | FAIL |
| Different column order | `t_agr_cred_restruct`: restructuring program and type exchange positions | FAIL | PASS | FAIL | FAIL |
| Different nested types | `t_xref_agr_prod`: `allowed_term_months` changes from ARRAY&lt;INT&gt; to ARRAY&lt;STRING&gt; | FAIL | PASS | FAIL | FAIL |
| Different partition columns | `t_xref_oper_type`: only shadow partitions the dictionary by `src_sys_id` | PASS | FAIL | PASS | FAIL |
| Different partition-column order | `t_agr_cred_acc`: shadow reverses `report_dt` and `src_sys_id` | PASS | FAIL | PASS | FAIL |
| Matching Hive schemas, different physical Parquet schemas | `t_plan_oper`: both catalogs declare `inc_flag INT`; shadow files contain INT64 | PASS | PASS | FAIL | FAIL |
| Missing table | `t_agr_cred_overdue`: shadow table is intentionally absent | ERROR | ERROR | ERROR | ERROR |

An inaccessible table or unreadable Parquet footer also results in ERROR, not PASS. Access-denied behavior depends on the environment and is not explicitly simulated by the sample manifest.

The strict batch returns **1 PASS, 8 FAIL and 1 ERROR** and exits with code **2**. These are expected results for the supplied sample, not the output of an automated test suite.

### Example output

For the planned-operation pair, the expected report is:

```text
SCHEMA COMPARISON
Production: cred_port_lp.t_plan_oper
Shadow:     cred_port_lp_shadow.t_plan_oper

Hive schema:       PASS
Partition columns: PASS
Parquet schema:    FAIL

Mismatch:
  Column: inc_flag
  Production: INT32
  Shadow:     INT64
  Check: Parquet schema

Overall result: FAIL
```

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

## Scope and limitations

- The catalog checks compare the data and partition schemas of two tables separately. The Parquet check compares physical file schemas between tables and detects schema variants within each table. It does not validate each file schema against its own Hive catalog schema.
- Physical checks read Parquet footers, not record contents. All visible files in the selected locations are inspected sequentially by the driver; metadata I/O can be substantial for large tables or many small files. For tables with catalog-tracked partitions, only registered partition locations are inspected.
- A table without readable Parquet data files reports ERROR for the physical check. Use `--catalog-only` for a metadata-only comparison (Parquet reports SKIPPED).
- A matching schema does not establish row-level data equivalence, validate all table properties or guarantee that a pipeline cutover will succeed. For business-key and field-level comparisons, see [Data Reconciliation](../data_reconciliation/README.md).
- The sample requires a writable, isolated Hive catalog and storage location. It is not designed to be rerun in a catalog containing the same table names.
