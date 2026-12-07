# Data Reconciliation

Compare the **values** in two Spark datasets that represent the same business entities. For example, a legacy loan portfolio and its platform replacement may have the same schema and still disagree on balances, statuses or which contracts exist.

Configure a pair of tables, views or SQL queries in YAML. The engine validates both snapshots and produces two distributed Parquet reports, one per business key and one per compared attribute. Use stable inputs throughout validation and reporting.

[Credit portfolio parallel-run example with DDL, sample rows and expected reports](../examples/credit_portfolio/README.md)

## Run the loan example

Requirements: Python 3.10+, Spark 3.5.x, Java 17 and PyYAML on the driver. From this directory:

```bash
python -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
spark-submit --master 'local[2]' reconciliation.py \
  --config examples/loans.yaml --output ./recon-output --run-id demo
```

[Loan configuration](examples/loans.yaml) · [Legacy query](examples/legacy.sql) · [Platform query](examples/platform.sql)

The default snapshot is April 30, 2025. Each side contains four synthetic contracts for that date. Three keys match. Two matched contracts agree, including one where both attributes are NULL on both sides. One matched contract differs in two fields.

| contract_key | presence_status | comparison_status | mismatch_count |
| --- | --- | --- | ---: |
| L001 | BOTH | EQUAL | 0 |
| L002 | BOTH | DIFFERENT | 2 |
| L003 | LEFT_ONLY | NOT_APPLICABLE | NULL |
| L004 | RIGHT_ONLY | NOT_APPLICABLE | NULL |
| L005 | BOTH | EQUAL | 0 |

| contract_key | attribute_name | left_value | right_value | status |
| --- | --- | --- | --- | --- |
| L002 | balance | 200.00 | 210.00 | DIFFERENT |
| L002 | status | ACTIVE | CLOSED | DIFFERENT |

Read the two Parquet directories from Spark SQL:

```sql
SELECT * FROM parquet.`./recon-output/run_id=demo/recon_rows` ORDER BY contract_key;
SELECT * FROM parquet.`./recon-output/run_id=demo/recon_attributes` ORDER BY contract_key, attribute_name;
```

## Validate a snapshot before writing reports

From the same directory, inspect the March snapshot with the same configuration.

```bash
spark-submit --master 'local[2]' reconciliation.py \
  --config examples/loans.yaml --dry-run --param as_of=2025-03-31
```

A dry run resolves the inputs, validates the selected schema and scans both sides for bad keys. On success it prints the generated join and report queries. It skips the comparison join, the attribute expansion and all report writes. The SQL preview labels projected keys and attributes with their source names. `{left}`, `{right}` and `{wide}` stand for Spark relations bound at execution.

Remove `--dry-run` and add `--run-id march` to publish the March reports. Both sides contain contract `L001` on March 31. The attribute report shows its balance changing from `90.00` to `95.00`.

## YAML contract

Keep `version: 1` at the document root. `reconciliation.left`, `right` and `keys` are required. Unknown options, repeated YAML mapping keys and invalid combinations fail during configuration loading.

| Configuration under `reconciliation` | Behavior |
| --- | --- |
| `left`, `right` | Use `{type: table, name: db.table}`, `{type: view, name: db.view}`, or `{type: sql, file: query.sql}`. SQL files contain a single trusted SELECT or WITH query and resolve relative to the YAML file on the driver. |
| `parameters` | Optional named scalar values. Use `:as_of` in a SQL file or source filter. The CLI accepts repeatable `--param name=value` overrides for declared names. Spark binds typed literals. Quote a YAML string such as `"001"` to preserve leading zeroes. |
| `left.filter`, `right.filter` | Optional Spark SQL predicates over the respective source columns. They run before schema and key validation. Use the same business snapshot on both sides. |
| `validation` | The rules `duplicate_keys`, `null_keys` and `schema_mismatch` all default to `fail`. A different policy is a configuration error. |
| `keys` | An ordered list such as `[contract_key]` or `[contract_key, snapshot_date]`. The complete tuple must be unique on each side and every component must be non-NULL. Types must match. |
| `attributes.mode: auto` | Compare every non-key column except the optional `exclude` list. A difference in the remaining column sets is an input error. This is the default mode. |
| `attributes.mode: explicit` | Compare exactly the non-key columns in `include`. Use the exact source spellings. Selected types must match. An empty list requests presence-only reconciliation. |
| `context_columns` | Optional fields present on both sides, retained as typed `left_context` and `right_context` structs in both reports. In auto mode, add them to `exclude` if they are only for grouping. |
| `output.report_mode` | `differences_only` (default) or `all`. Applies only to attribute detail. In the example, `all` returns six comparisons: four equal and two different. |
| `output.path` | Local filesystem or HDFS output root. `--output` overrides it. Each successful run publishes a fresh `run_id=<id>` directory. Omit `--run-id` for a generated UUID. |

`recon_rows` preserves the original typed key columns, in the configured order. One-sided keys have no attribute comparisons and a NULL mismatch count. Matched rows with zero selected attributes have a count of zero. Map-valued comparisons, including nested maps, require normalization in the source query. Output order is unspecified.

## Validation failures

| Condition | Diagnostic or behavior |
| --- | --- |
| Malformed YAML or duplicate mapping key | The file path and YAML location identify the error. |
| Missing table, SQL file or parameter used in a query | The error identifies the source side and its table, view or file. |
| A key or selected attribute is missing or has a different Spark type | Validation reports the column. Type differences include decimal precision and scale and nested array or struct types. Normalize these in a source query if the business definitions agree. |
| A key contains NULL or a complete key occurs more than once | The run reports up to five offending tuples per side in key order, with field names, values and occurrence counts. |

For a key of `[contract_id, snapshot_date]`, two different dates for one contract are valid. A repeat of the same contract on the same date produces a diagnostic such as `left: duplicate key (contract_id='L001', snapshot_date=datetime.date(2025, 3, 31)), occurrences=2`. Key checks apply to the filtered inputs. On a validation failure the CLI exits with an error before publishing either report.

## How comparison works

1. Validate the selected schemas. Group each side by its full key and reject NULL components or duplicate tuples before joining. This prevents a many-to-many join from multiplying mismatches.
2. Add a presence marker to each source and perform a **FULL OUTER JOIN** on all key components. Markers distinguish a missing row from a present row with NULL business attributes. Key components stay separate.
3. Compute each attribute's equality flag using Spark SQL **`<=>` on the original types**. Both NULL is equal. NULL vs a value is different. Sum the failed comparisons for the row report.
4. Use **`STACK`** on matched rows to form the long-format attribute report. Values are cast to STRING for display only. Real SQL NULL values remain NULL. Both outputs reuse the cached joined data.
5. The CLI writes both Parquet datasets to a staging directory and publishes the pair with a single rename. An existing run ID is rejected. Business differences are successful comparison results. Invalid inputs and write failures fail the job.

## Use an existing Spark session

```python
from reconciliation import reconcile

with reconcile(
    spark,
    spark.table("risk_legacy.loans"),
    spark.table("risk_platform.loans"),
    keys=["contract_id", "snapshot_date"],
    attributes=["balance", "status"],
    report_mode="differences_only",
) as reports:
    reports.rows.orderBy("contract_id", "snapshot_date").show()
    reports.attributes.show(truncate=False)
```

Consume or write both results inside the block. The engine releases the shared cache when the block exits. The caller retains its Spark session.

To validate or run a YAML job in Jupyter with the same session, call `run`.

```python
from datetime import date
from reconciliation import run

print(run(spark, "examples/loans.yaml", dry_run=True))
path = run(spark, "examples/loans.yaml", parameters={"as_of": date(2025, 3, 31)}, run_id="march")
```

For a configuration-only check, `load_config("examples/loans.yaml")` validates the YAML without a Spark session. Runtime validation checks the actual source schemas and key values.

For YARN cluster mode, provide PyYAML in the driver environment and ship the inputs together:

```bash
spark-submit --master yarn --deploy-mode cluster \
  --files examples/loans.yaml,examples/legacy.sql,examples/platform.sql \
  reconciliation.py --config loans.yaml --output hdfs:///user/me/reconciliation
```

## Verification

Run `python -m pytest -q`. The suite covers YAML syntax and policies, snapshot parameters, generated SQL, key diagnostics on both sides, typed comparisons, empty inputs and Parquet publication.
