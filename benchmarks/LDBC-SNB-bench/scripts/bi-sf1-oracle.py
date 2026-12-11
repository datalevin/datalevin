"""Evaluate the published Umbra SQL on the fixed SF1 graph with DuckDB."""
import argparse
import csv
import datetime
import itertools
import json
from pathlib import Path
import re
import runpy

import duckdb

VARIANTS = ("2a", "2b", "3", "5", "7", "8a", "8b", "9", "11", "14a", "14b",
            "16a", "16b", "17", "18")


def values(path):
    with path.open() as file:
        rows = csv.reader(file, delimiter="|")
        fields = [tuple(column.split(":")) for column in next(rows)]
        for row in itertools.islice(rows, 5):
            yield dict(zip((field for field, _ in fields), row)), dict(fields)


def sql_value(value, type_name):
    if type_name == "DATE":
        return datetime.date.fromisoformat(value)
    if type_name == "DATETIME":
        return datetime.datetime.fromisoformat(value)
    if type_name.startswith("INT") or type_name == "ID":
        return int(value)
    return value


def execute(db, sql, params, types):
    sql = re.sub(r"/\*.*?\*/", "", sql, flags=re.S)
    sql = re.sub(r"--[^\n]*", "", sql)
    if "delta" in params:
        sql = sql.replace(":delta hour", f"{int(params['delta'])} hour")
    args = []

    def substitute(match):
        key = match.group(1)
        args.append(sql_value(params[key], types[key]))
        return "?"

    statement = re.sub(r"(?<!:):([a-zA-Z]\w*)", substitute, sql)
    return db.execute(statement, args).fetchall()


def json_value(value):
    if isinstance(value, datetime.datetime):
        return value.isoformat(timespec="milliseconds")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("reference", type=Path)
    parser.add_argument("parameters", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    db = duckdb.connect(str(args.snapshot), read_only=True)
    db.execute("SET TimeZone='UTC'; SET memory_limit='5GB'; SET threads=4")
    mapping = runpy.run_path(str(args.reference / "common/result_mapping.py"))
    with args.output.open("w") as out:
        for variant in VARIANTS:
            number = int(variant.rstrip("ab"))
            source = args.reference / "umbra/queries" / f"bi-{number}.sql"
            sql = source.read_text()
            fields = mapping["result_mapping"][number]
            columns = [entry["name"] for entry in fields]
            for params, types in values(args.parameters / f"bi-{variant}.csv"):
                result = execute(db, sql, params, types)
                rows = [dict(zip(columns, map(json_value, row), strict=True))
                        for row in result]
                inputs = json.dumps(params)
                answers = json.dumps(rows)
                out.write(f"1|{variant}|{inputs}|{answers}\n")
            print(variant, flush=True)


if __name__ == "__main__":
    main()
