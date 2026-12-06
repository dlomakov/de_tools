"""Reconcile two keyed Spark datasets and publish the two Stage 1 reports."""

import argparse
import re
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import yaml
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import ArrayType, MapType, StructType


@dataclass(frozen=True)
class Reports:
    rows: DataFrame
    attributes: DataFrame


def _names(values, label):
    if not isinstance(values, (tuple, list)) or not all(isinstance(v, str) and v for v in values):
        raise ValueError(f"{label} must be a list of nonempty column names")
    if len(set(values)) != len(values):
        raise ValueError(f"Duplicate names in {label}")
    return list(values)


def _ident(name):
    return chr(96) + name.replace(chr(96), chr(96) * 2) + chr(96)


def _has_map(dtype):
    if isinstance(dtype, MapType):
        return True
    if isinstance(dtype, ArrayType):
        return _has_map(dtype.elementType)
    return isinstance(dtype, StructType) and any(_has_map(f.dataType) for f in dtype)


def _prepare(spark, left, right, keys, attributes, exclude, context):
    case_sensitive = spark.conf.get("spark.sql.caseSensitive") == "true"
    normalize = (lambda n: n) if case_sensitive else str.lower
    for side, frame in (("left", left), ("right", right)):
        if len(set(map(normalize, frame.columns))) != len(frame.columns):
            raise ValueError(f"{side}: ambiguous source column names")
        missing = set(keys + context) - set(frame.columns)
        if missing:
            raise ValueError(f"{side}: missing required columns {sorted(missing)}")

    if attributes is None:
        ignored = set(keys + exclude)
        attributes = [c for c in left.columns if c not in ignored]
        other = set(right.columns) - ignored
        if set(attributes) != other:
            raise ValueError(f"Auto attribute sets differ: {sorted(set(attributes) ^ other)}")
        unknown = set(exclude) - set(left.columns + right.columns)
        if unknown:
            raise ValueError(f"Unknown excluded columns: {sorted(unknown)}")
    elif exclude or set(attributes) & set(keys):
        raise ValueError("Explicit attributes cannot contain keys or use exclude")

    reserved = {"presence_status", "comparison_status", "mismatch_count", "attribute_name",
                "left_value", "right_value", "status"}
    if context:
        reserved.update(("left_context", "right_context"))
    if set(map(normalize, keys)) & reserved:
        raise ValueError("A key collides with a report column name")

    for name in keys + attributes:
        if name not in left.columns or name not in right.columns:
            raise ValueError(f"Missing comparison column: {name}")
        a, b = left.schema[name].dataType, right.schema[name].dataType
        if a != b:
            raise ValueError(f"Type mismatch for {name}: {a.simpleString()} vs {b.simpleString()}")
        if _has_map(a):
            raise ValueError(f"Map comparison is unsupported: {name}. Normalize it in a source view.")

    def project(frame):
        fields = [f"{_ident(k)} AS k{i}" for i, k in enumerate(keys)]
        fields += [f"{_ident(a)} AS v{i}" for i, a in enumerate(attributes)]
        if context:
            fields.append("struct(" + ", ".join(_ident(c) for c in context) + ") AS ctx")
        return frame.selectExpr(*fields, "true AS present")

    return project(left), project(right), attributes


def _validate_keys(spark, source, key_ids, side):
    columns = ", ".join(key_ids)
    has_null = " OR ".join(f"{k} IS NULL" for k in key_ids)
    bad = spark.sql(f"""
        SELECT ({has_null}) AS has_null, count(*) AS occurrences
        FROM {{source}} GROUP BY {columns}
        HAVING ({has_null}) OR count(*) > 1 LIMIT 1
    """, source=source).first()
    if bad:
        issue = "NULL key component" if bad.has_null else "duplicate key"
        raise ValueError(f"{side}: {issue} (occurrences: {bad.occurrences})")


@contextmanager
def reconcile(spark, left, right, keys, *, attributes=None, exclude=(),
              context_columns=(), report_mode="differences_only"):
    """Yield distributed row and attribute reports. Consume both inside the with block."""
    keys = _names(keys, "keys")
    if not keys:
        raise ValueError("At least one key is required")
    if report_mode not in ("differences_only", "all"):
        raise ValueError("report_mode must be differences_only or all")
    attributes = None if attributes is None else _names(attributes, "attributes")
    context = _names(context_columns, "context_columns")
    left, right, names = _prepare(spark, left, right, keys, attributes, _names(exclude, "exclude"), context)
    key_ids = [f"k{i}" for i in range(len(keys))]
    for side, frame in (("left", left), ("right", right)):
        _validate_keys(spark, frame, key_ids, side)

    select = [f"coalesce(l.{k}, r.{k}) AS {k}" for k in key_ids]
    select.append("""CASE WHEN l.present IS NULL THEN 'RIGHT_ONLY'
                          WHEN r.present IS NULL THEN 'LEFT_ONLY' ELSE 'BOTH' END AS presence_status""")
    context_ids = []
    if context:
        select += ["l.ctx AS left_context", "r.ctx AS right_context"]
        context_ids = ["left_context", "right_context"]
    for i in range(len(names)):
        select += [f"l.v{i} AS l{i}", f"r.v{i} AS r{i}", f"(l.v{i} <=> r.v{i}) AS eq{i}"]
    on = " AND ".join(f"l.{k} = r.{k}" for k in key_ids)
    wide = spark.sql(f"SELECT {', '.join(select)} FROM {{left}} l FULL OUTER JOIN {{right}} r ON {on}",
                     left=left, right=right).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        ids = key_ids + context_ids
        labels = keys + context_ids
        count = " + ".join(f"IF(eq{i}, 0, 1)" for i in range(len(names))) or "0"
        rows = wide.selectExpr(*ids, "presence_status",
                               f"IF(presence_status = 'BOTH', {count}, CAST(NULL AS INT)) AS mismatch_count")
        row_status = """CASE WHEN presence_status <> 'BOTH' THEN 'NOT_APPLICABLE'
                             WHEN mismatch_count = 0 THEN 'EQUAL' ELSE 'DIFFERENT' END AS comparison_status"""
        rows = rows.selectExpr(*ids, "presence_status", row_status, "mismatch_count").toDF(
            *labels, "presence_status", "comparison_status", "mismatch_count")

        if names:
            entries = [f":a{i}, CAST(l{i} AS STRING), CAST(r{i} AS STRING), eq{i}" for i in range(len(names))]
            details = spark.sql(f"""
                SELECT {', '.join(ids)}, stack({len(names)}, {', '.join(entries)})
                  AS (attribute_name, left_value, right_value, is_equal)
                FROM {{wide}} WHERE presence_status = 'BOTH'
            """, args={f"a{i}": name for i, name in enumerate(names)}, wide=wide)
            if report_mode == "differences_only":
                details = details.where("NOT is_equal")
            details = details.selectExpr(*ids, "attribute_name", "left_value", "right_value",
                                         "IF(is_equal, 'EQUAL', 'DIFFERENT') AS status")
        else:
            details = wide.limit(0).selectExpr(*ids, *["CAST(NULL AS STRING)"] * 4)
        yield Reports(rows, details.toDF(*labels, "attribute_name", "left_value", "right_value", "status"))
    finally:
        wide.unpersist()


def _fields(obj, allowed, label):
    if not isinstance(obj, dict):
        raise ValueError(f"{label} must be a mapping")
    unexpected = set(obj) - set(allowed)
    if unexpected:
        raise ValueError(f"Unsupported {label} options: {sorted(unexpected)}")
    return obj


def _source(spark, spec, base):
    _fields(spec, ("type", "name", "file", "label"), "source")
    kind = spec.get("type")
    if kind in ("table", "view") and spec.get("name") and "file" not in spec:
        return spark.table(spec["name"])
    if kind == "sql" and spec.get("file") and "name" not in spec:
        return spark.sql((base / spec["file"]).read_text(encoding="utf-8"))
    raise ValueError("Use type table/view with name, or type sql with file")


def _publish(spark, reports, output, run_id):
    """Publish both Parquet directories with one non-overwriting rename on local FS/HDFS."""
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        raise ValueError("run_id must contain only letters, digits, underscores or hyphens")
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    root = path(output)
    fs = root.getFileSystem(conf)
    root = fs.makeQualified(root)
    if root.toUri().getScheme() not in ("file", "hdfs"):
        raise ValueError("Stage 1 atomic publication supports file and hdfs output paths")
    final = path(root, "run_id=" + run_id)
    if fs.exists(final):
        raise FileExistsError(final.toString())
    staging = path(root, ".stage-" + uuid4().hex)
    try:
        reports.rows.write.parquet(path(staging, "recon_rows").toString())
        reports.attributes.write.parquet(path(staging, "recon_attributes").toString())
        fc = jvm.org.apache.hadoop.fs.FileContext.getFileContext(root.toUri(), conf)
        rename = jvm.org.apache.hadoop.fs.Options.Rename
        options = spark.sparkContext._gateway.new_array(rename, 1)
        options[0] = rename.NONE
        fc.rename(staging, final, options)
        return final.toString()
    finally:
        if fs.exists(staging):
            fs.delete(staging, True)


def run(spark, config_path, *, output=None, run_id=None):
    config_path = Path(config_path)
    doc = _fields(yaml.safe_load(config_path.read_text(encoding="utf-8")), ("version", "reconciliation"), "config")
    if doc.get("version") != 1:
        raise ValueError("Expected config version 1")
    cfg = _fields(doc["reconciliation"], ("name", "left", "right", "keys", "attributes",
                  "context_columns", "output"), "reconciliation")
    selection = _fields(cfg.get("attributes", {}), ("mode", "include", "exclude"), "attributes")
    mode = selection.get("mode", "auto")
    if mode not in ("auto", "explicit") or (mode == "explicit") != ("include" in selection):
        raise ValueError("Use auto without include, or explicit with an include list")
    if mode == "explicit" and not isinstance(selection["include"], list):
        raise ValueError("Explicit include must be a list")
    result = _fields(cfg.get("output", {}), ("path", "report_mode"), "output")
    destination = output or result.get("path")
    if not isinstance(destination, str) or not destination.strip():
        raise ValueError("Specify output.path or --output")
    left, right = (_source(spark, cfg[side], config_path.parent) for side in ("left", "right"))
    with reconcile(spark, left, right, cfg["keys"], attributes=selection.get("include"),
                   exclude=selection.get("exclude", []), context_columns=cfg.get("context_columns", []),
                   report_mode=result.get("report_mode", "differences_only")) as reports:
        return _publish(spark, reports, destination, uuid4().hex if run_id is None else run_id)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", help="Override the output root")
    parser.add_argument("--run-id", help="Unique run directory label (default: generated UUID)")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Data Reconciliation").enableHiveSupport().getOrCreate()
    try:
        print(run(spark, args.config, output=args.output, run_id=args.run_id))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
