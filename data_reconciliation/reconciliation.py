"""Reconcile two keyed Spark datasets with Spark SQL using a versioned YAML configuration."""

import argparse
import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from uuid import uuid4

import yaml
from pyspark import StorageLevel
from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import ArrayType, MapType, StructType


@dataclass(frozen=True)
class Reports:
    rows: DataFrame
    attributes: DataFrame


def _names(values, label):
    if not isinstance(values, (tuple, list)) or not all(isinstance(v, str) and v.strip() for v in values):
        raise ValueError(f"{label} must be a list of nonempty column names")
    if len(set(values)) != len(values):
        raise ValueError(f"Duplicate names in {label}")
    return list(values)


def _ident(name):
    return "`" + name.replace("`", "``") + "`"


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
            raise ValueError(f"Auto attribute sets differ: left only {sorted(set(attributes) - other)}, "
                             f"right only {sorted(other - set(attributes))}")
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
        for side, frame in (("left", left), ("right", right)):
            if name not in frame.columns:
                raise ValueError(f"Missing comparison column on {side}: {name}")
        a, b = left.schema[name].dataType, right.schema[name].dataType
        if a != b:
            left_type, right_type = a.simpleString(), b.simpleString()
            if left_type == right_type:
                left_type, right_type = a.json(), b.json()
            raise ValueError(f"Type mismatch for {name}: {left_type} vs {right_type}")
        if _has_map(a):
            raise ValueError(f"Map comparison is unsupported: {name}. Normalize it in a source view.")

    def project(frame):
        fields = [f"{_ident(k)} AS k{i}" for i, k in enumerate(keys)]
        fields += [f"{_ident(a)} AS v{i}" for i, a in enumerate(attributes)]
        if context:
            fields.append("struct(" + ", ".join(_ident(c) for c in context) + ") AS ctx")
        return frame.selectExpr(*fields, "true AS present")

    return project(left), project(right), attributes


def _key_errors(spark, source, keys, side):
    ids = [f"k{i}" for i in range(len(keys))]
    columns = ", ".join(ids)
    has_null = " OR ".join(f"{k} IS NULL" for k in ids)
    bad = spark.sql(f"""
        SELECT {columns}, COUNT(*) AS occurrences FROM {{source}}
        GROUP BY {columns} HAVING ({has_null}) OR COUNT(*) > 1
        ORDER BY {columns} LIMIT 5
    """, source=source).collect()
    errors = []
    for group in bad:
        values = [group[k] for k in ids]
        issues = []
        if None in values:
            issues.append("NULL key component")
        if group.occurrences > 1:
            issues.append("duplicate key")
        key = ", ".join(f"{name}={value!r}" for name, value in zip(keys, values))
        errors.append(f"{side}: {' and '.join(issues)} ({key}), occurrences={group.occurrences}")
    return errors


@dataclass(frozen=True)
class _Plan:
    keys: list
    names: list
    context_ids: list
    join: str
    rows: str
    attributes: str

    def preview(self):
        bindings = [f"-- k{i} = {_ident(key)}" for i, key in enumerate(self.keys)]
        bindings += [f"-- v{i}, :a{i} = {_ident(name)}" for i, name in enumerate(self.names)]
        return "\n".join(bindings) + "\n\n" + "\n\n".join((
            "-- Joined rows (left and right are projected sources)\n" + self.join,
            "-- recon_rows (wide is the joined result)\n" + self.rows,
            "-- recon_attributes\n" + self.attributes,
        ))


def _build_plan(keys, names, context, report_mode):
    key_ids = [f"k{i}" for i in range(len(keys))]
    fields = [f"coalesce(l.{k}, r.{k}) AS {k}" for k in key_ids]
    fields.append("CASE WHEN l.present IS NULL THEN 'RIGHT_ONLY' "
                  "WHEN r.present IS NULL THEN 'LEFT_ONLY' ELSE 'BOTH' END AS presence_status")
    context_ids = ["left_context", "right_context"] if context else []
    if context:
        fields += ["l.ctx AS left_context", "r.ctx AS right_context"]
    for i in range(len(names)):
        fields += [f"l.v{i} AS l{i}", f"r.v{i} AS r{i}", f"(l.v{i} <=> r.v{i}) AS eq{i}"]
    on = " AND ".join(f"l.{k} = r.{k}" for k in key_ids)
    join = "SELECT\n  " + ",\n  ".join(fields) + f"\nFROM {{left}} l FULL OUTER JOIN {{right}} r ON {on}"

    ids = ", ".join(key_ids + context_ids)
    count = " + ".join(f"IF(eq{i}, 0, 1)" for i in range(len(names))) or "0"
    rows = f"""SELECT {ids}, presence_status,
       CASE WHEN presence_status <> 'BOTH' THEN 'NOT_APPLICABLE'
            WHEN mismatch_count = 0 THEN 'EQUAL' ELSE 'DIFFERENT' END AS comparison_status,
       mismatch_count
FROM (SELECT {ids}, presence_status,
             IF(presence_status = 'BOTH', {count}, CAST(NULL AS INT)) AS mismatch_count
      FROM {{wide}}) counted"""
    if names:
        entries = [f":a{i}, CAST(l{i} AS STRING), CAST(r{i} AS STRING), eq{i}" for i in range(len(names))]
        stack = f"stack({len(names)}, " + ",\n               ".join(entries) + ")"
        attributes = f"""SELECT {ids}, attribute_name, left_value, right_value,
       IF(is_equal, 'EQUAL', 'DIFFERENT') AS status
FROM (SELECT {ids}, {stack} AS (attribute_name, left_value, right_value, is_equal)
      FROM {{wide}} WHERE presence_status = 'BOTH') details"""
        if report_mode == "differences_only":
            attributes += "\nWHERE NOT is_equal"
    else:
        empty = ", ".join(f"CAST(NULL AS STRING) AS {col}" for col in
                          ("attribute_name", "left_value", "right_value", "status"))
        attributes = f"SELECT {ids}, {empty} FROM {{wide}} WHERE FALSE"
    return _Plan(keys, names, context_ids, join, rows, attributes)


def _preflight(spark, left, right, keys, attributes, exclude, context_columns, report_mode):
    keys = _names(keys, "keys")
    if not keys:
        raise ValueError("At least one key is required")
    if report_mode not in ("differences_only", "all"):
        raise ValueError("report_mode must be differences_only or all")
    attributes = None if attributes is None else _names(attributes, "attributes")
    context = _names(context_columns, "context_columns")
    left, right, names = _prepare(spark, left, right, keys, attributes, _names(exclude, "exclude"), context)
    errors = []
    for side, frame in (("left", left), ("right", right)):
        errors.extend(_key_errors(spark, frame, keys, side))
    if errors:
        raise ValueError("\n".join(errors))
    return left, right, _build_plan(keys, names, context, report_mode)


@contextmanager
def _reports(spark, left, right, plan):
    wide = spark.sql(plan.join, left=left, right=right).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        labels = plan.keys + plan.context_ids
        rows = spark.sql(plan.rows, wide=wide).toDF(*labels, "presence_status", "comparison_status", "mismatch_count")
        bindings = {f"a{i}": name for i, name in enumerate(plan.names)}
        details = spark.sql(plan.attributes, args=bindings, wide=wide).toDF(
            *labels, "attribute_name", "left_value", "right_value", "status")
        yield Reports(rows, details)
    finally:
        wide.unpersist()


@contextmanager
def reconcile(spark, left, right, keys, *, attributes=None, exclude=(),
              context_columns=(), report_mode="differences_only"):
    """Yield distributed row and attribute reports. Consume both inside the with block."""
    prepared = _preflight(spark, left, right, keys, attributes, exclude, context_columns, report_mode)
    with _reports(spark, *prepared) as reports:
        yield reports


class _ConfigLoader(yaml.SafeLoader):
    def compose_mapping_node(self, anchor):
        # Check keys before SafeLoader expands YAML merge aliases.
        node = super().compose_mapping_node(anchor)
        seen = set()
        for key, _ in node.value:
            line = key.start_mark.line + 1
            if not isinstance(key, yaml.ScalarNode) or key.tag not in (
                    "tag:yaml.org,2002:str", "tag:yaml.org,2002:merge"):
                raise ValueError(f"Expected a string mapping key on line {line}")
            if key.value in seen:
                raise ValueError(f"Duplicate YAML key {key.value!r} on line {line}")
            seen.add(key.value)
        return node


def _fields(obj, label, allowed, required=()):
    if not isinstance(obj, dict):
        raise ValueError(f"{label} must be a mapping")
    missing = set(required) - obj.keys()
    if missing:
        raise ValueError(f"Missing {label} options: {sorted(missing)}")
    unexpected = obj.keys() - set(allowed)
    if unexpected:
        raise ValueError(f"Unsupported {label} options: {sorted(unexpected)}")


def _text(value, label):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be a nonempty string")


def _parameter(name, value):
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Invalid parameter name: {name!r}")
    if value is not None and not isinstance(value, (str, bool, int, float, date)):
        raise ValueError(f"Parameter {name!r} must be a scalar SQL literal")


def _check_config(doc):
    _fields(doc, "config", ("version", "reconciliation"), ("version", "reconciliation"))
    if type(doc["version"]) is not int or doc["version"] != 1:
        raise ValueError("Expected integer config version 1")
    cfg = doc["reconciliation"]
    _fields(cfg, "reconciliation", ("name", "left", "right", "keys", "attributes", "context_columns",
                                    "output", "validation", "parameters"), ("left", "right", "keys"))
    if "name" in cfg:
        _text(cfg["name"], "reconciliation.name")
    for side in ("left", "right"):
        spec = cfg[side]
        prefix = f"reconciliation.{side}"
        _fields(spec, prefix, ("type", "name", "file", "label", "filter"), ("type",))
        if spec["type"] not in ("table", "view", "sql"):
            raise ValueError(f"{prefix}.type must be table, view or sql")
        location = "file" if spec["type"] == "sql" else "name"
        _fields(spec, prefix, ("type", location, "label", "filter"), (location,))
        for field in (location, "label", "filter"):
            if field in spec:
                _text(spec[field], f"{prefix}.{field}")

    keys = _names(cfg["keys"], "reconciliation.keys")
    if not keys:
        raise ValueError("reconciliation.keys must contain at least one key")
    _names(cfg.get("context_columns", []), "reconciliation.context_columns")
    selection = cfg.get("attributes", {})
    _fields(selection, "reconciliation.attributes", ("mode", "include", "exclude"))
    mode = selection.get("mode", "auto")
    if mode == "auto" and "include" not in selection:
        _names(selection.get("exclude", []), "attributes.exclude")
    elif mode == "explicit" and "include" in selection and "exclude" not in selection:
        if set(_names(selection["include"], "attributes.include")) & set(keys):
            raise ValueError("attributes.include cannot contain keys")
    else:
        raise ValueError("Use attributes.mode auto with optional exclude, or explicit with include only")

    validation = cfg.get("validation", {})
    _fields(validation, "reconciliation.validation", ("duplicate_keys", "null_keys", "schema_mismatch"))
    for rule, policy in validation.items():
        if policy != "fail":
            raise ValueError(f"validation.{rule} must be 'fail'")
    params = cfg.get("parameters", {})
    if not isinstance(params, dict):
        raise ValueError("reconciliation.parameters must be a mapping")
    for name, value in params.items():
        _parameter(name, value)
    result = cfg.get("output", {})
    _fields(result, "reconciliation.output", ("report_mode", "path"))
    if "path" in result:
        _text(result["path"], "output.path")
    if result.get("report_mode", "differences_only") not in ("differences_only", "all"):
        raise ValueError("output.report_mode must be differences_only or all")
    return cfg


def load_config(path):
    """Read and validate a version 1 file without starting Spark or accessing a source."""
    try:
        return _check_config(yaml.load(Path(path).read_text(encoding="utf-8"), Loader=_ConfigLoader))
    except (ValueError, yaml.YAMLError) as exc:
        raise ValueError(f"{path}: {exc}") from exc


def _source(spark, spec, base, parameters, side):
    location = spec.get("file") or spec.get("name")
    try:
        if spec["type"] == "sql":
            query = (base / location).read_text(encoding="utf-8").strip().removesuffix(";")
            frame = spark.sql(f"SELECT * FROM (\n{query}\n) src", args=parameters)
        else:
            frame = spark.table(location)
        if "filter" in spec:
            # Spark formats the relation placeholder; braces in the SQL predicate are literal.
            predicate = spec["filter"].replace("{", "{{").replace("}", "}}")
            frame = spark.sql(f"SELECT * FROM {{source}} WHERE (\n{predicate}\n)",
                              args=parameters, source=frame)
        return frame
    except (OSError, PySparkException) as exc:
        raise ValueError(f"{side} source {location!r}: {exc}") from exc


def _check_run_id(run_id):
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        raise ValueError("run_id must contain only letters, digits, underscores or hyphens")


def _publish(spark, reports, output, run_id):
    """Publish both Parquet directories with one non-overwriting rename on local FS/HDFS."""
    _check_run_id(run_id)
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    root = path(output)
    fs = root.getFileSystem(conf)
    root = fs.makeQualified(root)
    if root.toUri().getScheme() not in ("file", "hdfs"):
        raise ValueError("Atomic publication supports file and hdfs output paths")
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


def _run(spark, cfg, base, *, output, run_id, parameters, dry_run):
    bindings = dict(cfg.get("parameters", {}))
    for name, value in (parameters or {}).items():
        _parameter(name, value)
        if name not in bindings:
            raise ValueError(f"Undeclared parameter: {name}")
        bindings[name] = value
    selection = cfg.get("attributes", {})
    result = cfg.get("output", {})
    destination = output if output is not None else result.get("path")
    if not dry_run:
        _text(destination, "output.path or --output")
        run_id = uuid4().hex if run_id is None else run_id
        _check_run_id(run_id)
    left, right = (_source(spark, cfg[side], base, bindings, side) for side in ("left", "right"))
    left, right, plan = _preflight(spark, left, right, cfg["keys"], selection.get("include"),
                                   selection.get("exclude", []), cfg.get("context_columns", []),
                                   result.get("report_mode", "differences_only"))
    if dry_run:
        return "Validation passed\n" + plan.preview()
    with _reports(spark, left, right, plan) as reports:
        return _publish(spark, reports, destination, run_id)


def run(spark, config_path, *, output=None, run_id=None, parameters=None, dry_run=False):
    """Return the published path, or validate both inputs and return the SQL preview."""
    path = Path(config_path)
    return _run(spark, load_config(path), path.parent, output=output, run_id=run_id,
                parameters=parameters, dry_run=dry_run)


def _cli_parameters(items):
    values = {}
    for item in items:
        name, sep, raw = item.partition("=")
        if not sep or not raw.strip():
            raise ValueError("--param expects name=value (a YAML scalar)")
        if name in values:
            raise ValueError(f"Repeated --param {name}")
        value = yaml.safe_load(raw)
        _parameter(name, value)
        values[name] = value
    return values


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", help="Override the output root")
    parser.add_argument("--run-id", help="Unique run directory label (default: generated UUID)")
    parser.add_argument("--dry-run", action="store_true", help="Validate schemas and keys and print the generated SQL")
    parser.add_argument("--param", action="append", default=[], metavar="NAME=VALUE",
                        help="Override a declared SQL parameter with a YAML scalar (repeatable)")
    args = parser.parse_args()
    try:
        cfg = load_config(args.config)
        parameters = _cli_parameters(args.param)
    except (ValueError, OSError, yaml.YAMLError) as exc:
        parser.error(str(exc))
    spark = SparkSession.builder.appName("Data Reconciliation").enableHiveSupport().getOrCreate()
    try:
        print(_run(spark, cfg, args.config.parent, output=args.output, run_id=args.run_id,
                   parameters=parameters, dry_run=args.dry_run))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
