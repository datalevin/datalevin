"""Encode the pinned STATS CSVs and translate the complete published SQL grammar."""
import csv
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path

out = Path(os.environ["STATS_OUT"])
artifact = out / "artifact"
source = artifact / "datasets/stats_simplified"
tables = sorted(p.stem for p in source.glob("*.csv"))
references = {c: t for t, cols in {"users": ["UserId", "OwnerUserId", "LastEditorUserId"],
                                    "posts": ["PostId", "RelatedPostId", "ExcerptPostId"]}.items() for c in cols}


def eid(table, key):
    assert -(2**31) <= key < 2**31
    return (tables.index(table) + 1) * 2**32 + 2**31 + key


def scalar(column, value):
    if column in ["Date", "CreationDate"]:
        return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp())
    if column in references:
        return eid(references[column], int(value))
    return int(value)


metadata = {}
for table in tables:
    with (source / (table + ".csv")).open() as f, (out / (table + ".tsv")).open("w") as dst:
        r = csv.DictReader(f)
        cols = r.fieldnames
        assert cols[0] == "Id"
        seen = set()
        for row in r:
            key = int(row["Id"])
            assert key not in seen
            seen.add(key)
            dst.write("\t".join([str(eid(table, key))] +
                                [str(scalar(c, row[c])) if row[c] else "" for c in cols]) + "\n")
        metadata[table] = {"columns": cols, "rows": len(seen),
                           "references": {c: references[c] for c in cols if c in references}}
(out / "tables.json").write_text(json.dumps(metadata))
templates = {}
work = []
for line in (artifact / "workloads/stats_CEB/stats_CEB.sql").read_text().splitlines():
    answer, sql = line.split("||")
    match = re.fullmatch(r"SELECT COUNT\(\*\) FROM (.+?) WHERE (.+);", sql.strip(), re.I)
    tables_used = {}
    for table_alias in match[1].split(","):
        table, alias = re.fullmatch(r"(\w+) as (\w+)", table_alias.strip(), re.I).groups()
        assert table in metadata
        tables_used[alias] = table
    parent = {}

    def root(x):
        if x not in parent:
            parent[x] = x
        if x != parent[x]:
            parent[x] = root(parent[x])
        return parent[x]

    joins, restrictions = [], []
    for condition in re.split(r"\s+AND\s+", match[2], flags=re.I):
        left, operator, right = re.fullmatch(r"(\w+\.\w+)\s*(<=|>=|=|<|>)\s*(.+)", condition.strip()).groups()
        if re.fullmatch(r"\w+\.\w+", right):
            assert operator == "="
            parent[root(right)] = root(left)
            joins.append(tuple(sorted([left, right])))
        else:
            restrictions.append((left, operator, right))
    slots = {}
    for col in parent:
        if col.endswith(".Id"):
            slots[root(col)] = "?row_" + col.split(".")[0]
    for col in parent:
        slots.setdefault(root(col), "?join_" + root(col).replace(".", "_"))
    clauses = []
    # The primary-key fact witnesses existence, including for dangling foreign keys.
    for alias, table in tables_used.items():
        clauses.append(f"[?row_{alias} :{table}/Id ?pk_{alias}]")
    for col in parent:
        alias, name = col.split(".")
        if name != "Id":
            assert name in references
            clauses.append(f"[?row_{alias} :{tables_used[alias]}/{name} {slots[root(col)]}]")
    filtered = {}
    for col, operator, literal in restrictions:
        alias, name = col.split(".")
        assert name in metadata[tables_used[alias]]["columns"]
        v = scalar(name, literal.removesuffix("::timestamp").strip("'"))
        var = "?f_" + col.replace(".", "_")
        if col not in filtered:
            clauses.append(f"[?row_{alias} :{tables_used[alias]}/{name} {var}]")
            filtered[col] = var
        clauses.append(f"[({operator} {var} {v})]")
    shape = tuple(sorted(joins))
    family = templates.setdefault(shape, f"T{len(templates)+1:02d}")
    work.append(dict(id=len(work)+1, template=family, joins=shape, sql=sql, answer=int(answer),
                     query="[:find " + " ".join("?row_" + a for a in tables_used) +
                           " :where " + " ".join(clauses) + "]"))
assert len(work) == 146
(out / "workload.json").write_text(json.dumps(work))
print(len(work), "queries,", len(templates), "distinct join edge sets,", sum(m["rows"] for m in metadata.values()), "rows")
