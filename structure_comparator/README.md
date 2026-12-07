# Structure Comparator

Compare two Hive tables. Run a single comparison from a Scala notebook or check a release list in one Spark application.

[Scala source](src/main/scala/StructureComparator.scala) · [Hive examples](examples/schema_cases.hql) · [Example batch](examples/pairs.tsv)

[Credit portfolio parallel-run example with DDL, sample rows and expected reports](../examples/credit_portfolio/README.md)

## 1. What the three checks cover

| Report line | What is compared | Example that fails |
| --- | --- | --- |
| **Hive schema** | Declared data columns, membership, relative order, types, decimal precision and scale, nested structs, array elements, map keys and values, and catalog nullability | `risk_stage INT` in production and `risk_stage BIGINT` in shadow |
| **Partition columns** | The declared partition keys, their types and their order, independently of data columns | `(snapshot_dt, region)` becomes `(region, snapshot_dt)` |
| **Parquet schema** | Physical fields in file footers, across tables and within each table. Includes order, primitive types, repetition, logical annotations exposed by the reader, field IDs and decimal metadata | Both tables declare `INT`, but shadow contains an `INT64` file |

Every full comparison prints these three verdicts. The ten examples in section 7 are ten different inputs. Comparing a table with itself can still detect incompatible files within it, for example after a writer changed the type of a column.

```text
SCHEMA COMPARISON
Production: risk_core.loans
Shadow:     risk_shadow.loans

Hive schema:       FAIL
Partition columns: PASS
Parquet schema:    PASS

Mismatch:
  Column: risk_stage
  Production: INT
  Shadow:     STRING

Overall result: FAIL
```

## 2. Inputs, parameters and exit codes

| Input or flag | Behavior |
| --- | --- |
| `<production_table> <shadow_table>` | Compare one pair of permanent tables by name in the current database or as `database.table`. |
| `--pairs-file <pairs.tsv>` | Compare a UTF-8 list in file order. Each row has two table names separated by one tab. Blank lines and lines starting with `#` are ignored. Use this in place of the two positional names. The driver validates the entire file before starting. |
| `--strict` | Return exit code 1 for a schema mismatch. All calls check the same schema rules, including column order and additional shadow fields. Without this flag the CLI still prints FAIL, but a completed comparison exits 0. |
| `--fail-on-diff` | Alias for `--strict`. |
| `--catalog-only` | Run the two catalog checks and print `Parquet schema: SKIPPED`. Useful for an initial review, empty tables or tables in other storage formats. |
| `--help` | Print usage. |

| Comparison result | Strict CLI or typed Scala call | Report-only CLI |
| --- | ---: | ---: |
| PASS | 0 | 0 |
| FAIL | 1 | 0 |
| ERROR | 2 | 2 |

An unavailable table, permission failure, unreadable footer or empty set of physical files yields **ERROR** in a full run. If a Parquet read fails, completed catalog checks retain their own verdicts. Invalid arguments and malformed manifests return 2 before comparison.

## 3. How a run works

1. The comparator uses the supplied Spark session, then looks for an active or default session. If necessary it opens a session with the configured Spark master and Hive catalog by default. It stops a session it creates after the entire run.
2. It reads data and partition declarations from the Spark V1 catalog. Names follow `spark.sql.caseSensitive`. A column insertion is reported separately from a change in the relative order of shared fields.
3. For Parquet tables it lists registered partition locations, including custom locations, or walks the table root where appropriate. It skips staging and hidden files and reads each visible file's footer. Within each table it compares every distinct schema to the first file by path, then compares the two tables' reference schemas. A self-comparison scans the location once.
4. For a batch, it processes the pairs sequentially in one session, including pairs after a FAIL or ERROR. The summary counts **pairs**, lists those that need attention and uses `ERROR > FAIL > PASS` for the overall verdict.

The check covers schema structure. Row counts, business values, compression and statistics are outside its scope. The Hive and Parquet checks each compare production with shadow. Two tables with the same incorrect catalog declaration and the same files can still match. Run full release checks against stable locations because file listings and footer reads can overlap with writes.

## 4. Build the JAR with sbt

From the repository root:

```bash
cd structure_comparator
sbt clean test package
```

The default build uses Spark **2.4.7**, Scala **2.11.12**, sbt **1.5.8** and JDK **8**. It creates `target/scala-2.11/structure_comparator_2.11-1.1.0.jar`. Spark and Hadoop dependencies come from the cluster.

For a Spark 3.2.1 distribution built with Scala 2.12.15, use the matching versions:

```bash
sbt -Dspark.version=3.2.1 -Dscala.version.for.spark=2.12.15 clean test package
```

Use the resulting `target/scala-2.12/structure_comparator_2.12-1.1.0.jar` for that cluster. Configure the driver with the metastore and filesystem settings used by the target tables. Run the commands below from `structure_comparator/`.

## 5. Run with spark-submit

**One pair on YARN**

```bash
JAR=target/scala-2.11/structure_comparator_2.11-1.1.0.jar
spark-submit --master yarn --class StructureComparator "$JAR" \
  --strict risk_core.loans risk_shadow.loans
```

**A release list, including a list of 40 pairs**

Make one row per pair in the same format as [pairs.tsv](examples/pairs.tsv). In YARN cluster mode, ship the file to the driver using `--files`. The application opens the localized basename.

```bash
spark-submit --master yarn --deploy-mode cluster \
  --files examples/pairs.tsv --class StructureComparator "$JAR" \
  --strict --pairs-file pairs.tsv
```

For YARN client mode use `--pairs-file examples/pairs.tsv` directly when the path is available on the driver's host. The manifest argument is a driver-local filename. Table locations can be on HDFS.

## 6. Run in Jupyter or spark-shell

In Apache Toree, run the entire [Scala source](src/main/scala/StructureComparator.scala) in one cell. In `spark-shell`, load the same file with `:load src/main/scala/StructureComparator.scala`. Then run:

```scala
val code = StructureComparator.main("risk_core.loans", "risk_shadow.loans", Some(spark))
```

Omit `Some(spark)` to use the active session or create one. To compare a collection of pairs, pass a Scala `Seq` or `List`:

```scala
val pairs = Seq(
  "risk_core.loans"     -> "risk_shadow.loans",
  "risk_core.borrowers" -> "risk_shadow.borrowers",
  "risk_core.payments"  -> "risk_shadow.payments"
)
val batchCode = StructureComparator.main(pairs, Some(spark))
```

For CLI flags in a notebook, use the overload that takes the existing session and returns an integer:

```scala
val code = StructureComparator.main(spark, Array("--strict", "--catalog-only", "--pairs-file", "pairs.tsv"))
```

The original `StructureComparator.main(Array("risk_core.loans", "risk_shadow.loans"))` also prints a report. Its Scala return type is `Unit`. Use the integer-returning overloads above when subsequent cells need the outcome.

## 7. Reproduce the ten scenarios

Run [schema_cases.hql](examples/schema_cases.hql) with Beeline against the same metastore used by Spark. Choose a dedicated HDFS directory writable by the fixture owner. The script creates external Parquet tables in the reserved demo database `schema_cmp_demo` and uses `INSERT OVERWRITE` for their example rows. Reuse the same root on subsequent runs.

```bash
beeline -u "$HIVE_JDBC_URL" \
  --hivevar fixture_root="/user/$USER/structure_comparator_demo" \
  -f examples/schema_cases.hql
```

Run the supplied TSV in full strict mode. Names below omit the common `schema_cmp_demo.` prefix.

| Case | Production → shadow | Hive | Partitions | Parquet |
| --- | --- | --- | --- | --- |
| 1. Equal schemas, different row values | `prod_stage → shadow_match` | PASS | PASS | PASS |
| 2. Extra shadow field | `prod_stage → shadow_extra` | FAIL | PASS | FAIL |
| 3. INT vs BIGINT | `prod_stage → shadow_bigint` | FAIL | PASS | FAIL |
| 4. DECIMAL(18,2) vs DECIMAL(20,4) | `prod_decimal → shadow_decimal` | FAIL | PASS | FAIL |
| 5. Data field order | `prod_stage → shadow_order` | FAIL | PASS | FAIL |
| 6. ARRAY&lt;INT&gt; vs ARRAY&lt;STRING&gt; | `prod_array → shadow_array` | FAIL | PASS | FAIL |
| 7. Partition key membership | `prod_part → shadow_part_key` | PASS | FAIL | PASS |
| 8. Partition key order | `prod_part → shadow_part_order` | PASS | FAIL | PASS |
| 9. Equal Hive declarations, different files | `prod_stage → shadow_physical` | PASS | PASS | FAIL |
| 10. Missing shadow table | `prod_stage → shadow_missing` | ERROR | ERROR | ERROR |

Expected batch totals: **10 pairs · 1 PASS · 8 FAIL · 1 ERROR**. The final verdict is ERROR and the strict process exit code is 2. The missing table is intentional. In case 9, `shadow_physical` declares an INT over the BIGINT files written by `shadow_bigint`. All ordinary Hive queries in the fixture write through the correctly typed table.

**Permission-denied variant of case 10.** The fixture also populates `shadow_restricted`. On an HDFS cluster that enforces directory permissions, restrict **only its dedicated demo directory** as the fixture owner, then compare `prod_stage` and `shadow_restricted` as a different, non-privileged user with catalog access and read/traverse permission on the rest of the fixture. For example, with the path above:

```bash
hdfs dfs -chmod 700 "/user/$USER/structure_comparator_demo/shadow_restricted"
```

If only the shadow directory is denied, both catalog checks should PASS, Parquet should report ERROR, and the overall result should be ERROR. If metastore authorization denies the lookup itself, every requested check reports ERROR. The supplied ten-row manifest uses the missing table so its results are reproducible under a single identity.
