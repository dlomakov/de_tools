# Data Reconciliation

Compare the **values** in two Spark datasets that represent the same business entities. For example, a legacy loan portfolio and its platform replacement may have the same schema and still disagree on balances, statuses or which contracts exist.

Stage 1 accepts tables, views or SQL queries and produces two distributed reports. Normalize source-specific names, business logic and snapshot dates in the input views or queries. Use stable inputs throughout a run.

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

Each query supplies four synthetic contracts. Three keys match. Two matched contracts agree, including one where both attributes are NULL on both sides. One matched contract differs in two fields.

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

## Input contract

| Configuration under `reconciliation` | Behavior |
| --- | --- |
| `left`, `right` | Use `{type: table, name: db.table}`, `{type: view, name: db.view}`, or `{type: sql, file: query.sql}`. SQL files contain trusted result-producing queries and resolve relative to the YAML file on the driver. |
| `keys` | An ordered list such as `[contract_key]` or `[contract_key, snapshot_date]`. The complete tuple must be unique on each side and every component must be non-NULL. Types must match. |
| `attributes.mode: auto` | Compare every non-key column except the optional `exclude` list. A difference in the remaining column sets is an input error. This is the default mode. |
| `attributes.mode: explicit` | Compare exactly the non-key columns in `include`. Use the exact source spellings. Selected types must match. An empty list requests presence-only reconciliation. |
| `context_columns` | Optional fields present on both sides, retained as typed `left_context` and `right_context` structs in both reports. In auto mode, add them to `exclude` if they are only for grouping. |
| `output.report_mode` | `differences_only` (default) or `all`. Applies only to attribute detail. In the example, `all` returns six comparisons: four equal and two different. |
| `output.path` | Local filesystem or HDFS output root. `--output` overrides it. Each successful run publishes a fresh `run_id=<id>` directory. Omit `--run-id` for a generated UUID. |

`recon_rows` preserves the original typed key columns, in the configured order. One-sided keys have no attribute comparisons and a NULL mismatch count. Matched rows with zero selected attributes have a count of zero. Map-valued comparisons, including nested maps, require normalization in the source query. Output order is unspecified.

## How Stage 1 works

1. Validate the selected schemas. Group each side by its full key and reject NULL components or duplicate tuples before joining. This prevents a many-to-many join from multiplying mismatches.
2. Add a presence marker to each source and perform a **FULL OUTER JOIN** on all key components. Markers distinguish a missing row from a present row with NULL business attributes. Key components stay separate.
3. Compute each attribute's equality flag using Spark SQL **`<=>` on the original types**. Both NULL is equal. NULL vs a value is different. Sum the failed comparisons for the row report.
4. Use **`STACK`** on matched rows to form the long-format attribute report. Values are cast to STRING for display only. Real SQL NULL values remain NULL. Both outputs reuse the cached joined data.
5. The CLI writes both Parquet datasets to a staging directory and publishes the pair with a single rename. An existing run ID is rejected. Business differences are successful comparison results; invalid inputs or write failures fail the job.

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

For YARN cluster mode, provide PyYAML in the driver environment and ship the inputs together:

```bash
spark-submit --master yarn --deploy-mode cluster \
  --files examples/loans.yaml,examples/legacy.sql,examples/platform.sql \
  reconciliation.py --config loans.yaml --output hdfs:///user/me/reconciliation
```

## Verification

Run `python -m pytest -q`. The tests use local Spark, including the complete loan example, composite keys, typed equality, NULL and duplicate keys, schema errors, empty inputs and Parquet publication.
