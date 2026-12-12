"""Prepare and verify the read queries in Cozo v0.7.6's Pokec benchmark."""

import argparse
from collections import Counter
import csv
import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import random
import re
import statistics
import tempfile
import time
from urllib.request import urlopen


VERTEX = re.compile(
    r'CREATE \(:User \{id: (\d+), completion_percentage: (\d+)'
    r'(?:, gender: "(\w+)", age: (\d+))?\}\);'
)
EDGE = re.compile(
    r'MATCH \(n:User \{id: (\d+)\}\), \(m:User \{id: (\d+)\}\) '
    r'CREATE \(n\)-\[e: Friend\]->\(m\);'
)
AGGREGATES = (
    "aggregation_group", "aggregation_count", "aggregation_filter",
    "aggregation_min_max",
)
POINT = (
    "single_vertex_read",
    *(f"expansion_{depth}_{kind}" for depth in range(1, 5)
      for kind in ("plain", "filter")),
    "neighbours_2_plain", "neighbours_2_filter_only",
    "neighbours_2_data_only", "neighbours_2_filter_data",
    "pattern_cycle", "pattern_long", "pattern_short",
)
LIMITED = {"pattern_long", "pattern_short"}
SMALL_URL = ("https://s3.eu-west-1.amazonaws.com/deps.memgraph.io/"
             "dataset/pokec/benchmark/pokec_small_import.cypher")
SMALL_SHA256 = ("3e64bffd118c18a23342233f30fc710b"
                "753f4ea173a2d166351a28b44976c308")


def source_queries(source):
    text = source.read_text()
    strings = {}
    for name in (*AGGREGATES, *POINT):
        body = text.split(f"fn {name}()", 1)[1].split("\n}", 1)[0]
        raw = re.search(r'\.run_script\(\s*(?:r#"(.*?)"#|"([^"\n]*)")',
                        body, re.DOTALL)
        if not raw:
            raise ValueError(f"Could not extract upstream query {name}")
        strings[name] = (raw[1] or raw[2]).strip()
    return strings


def parse_graph(source, output):
    users = {}
    friends = {}
    with source.open() as raw, (output / "users.tsv").open("w") as profiles, \
            (output / "friends.tsv").open("w") as edges:
        vertex_out = csv.writer(profiles, delimiter="\t", lineterminator="\n")
        edge_out = csv.writer(edges, delimiter="\t", lineterminator="\n")
        seen = 0
        for number, text in enumerate(raw, 1):
            line = text.strip()
            if match := VERTEX.fullmatch(line):
                uid, percent = map(int, match.group(1, 2))
                gender, age = match.group(3, 4)
                if uid in users or uid < 1:
                    raise ValueError(f"Invalid vertex on line {number}")
                profile = (percent, gender, None if age is None else int(age))
                users[uid] = profile
                vertex_out.writerow((uid, *profile))
            elif match := EDGE.fullmatch(line):
                start, end = map(int, match.groups())
                friends.setdefault(start, set()).add(end)
                edge_out.writerow((start, end))
                seen += 1
            elif line and line != ";":
                raise ValueError(f"Unexpected Pokec input on line {number}")
    if seen != sum(map(len, friends.values())):
        raise ValueError("Repeated directed edge in the snapshot")
    if set(friends).difference(users) or any(
        peer not in users for peers in friends.values() for peer in peers
    ):
        raise ValueError("An edge endpoint is missing from the profiles")
    return users, friends, seen


def digest(rows, name):
    if name == "aggregation_min_max":
        rows = [(low, high, f"{mean:.8f}") for low, high, mean in rows]
    encoded = sorted(json.dumps(row, separators=(",", ":"), ensure_ascii=False)
                     for row in rows)
    return hashlib.sha256("\n".join(encoded).encode()).hexdigest()


def expected_reads(users, friends, uid):
    frontiers = [{uid}]
    for _ in range(4):
        frontiers.append({v for u in frontiers[-1] for v in friends.get(u, ())})
    one, two, three, four = frontiers[1:]
    def adult(vertex):
        return (users[vertex][2] or 0) >= 18

    def ids(vertices):
        return [(vertex,) for vertex in vertices]

    neighbors = one | two
    predecessors = {u for u, peers in friends.items() if peers & three}
    return {
        "single_vertex_read": [users[uid]],
        **{f"expansion_{depth}_plain": ids(level)
           for depth, level in enumerate((one, two, three, four), 1)},
        **{f"expansion_{depth}_filter": ids(
            level if depth == 4 else filter(adult, level))
           for depth, level in enumerate((one, two, three, four), 1)},
        "neighbours_2_plain": ids(neighbors),
        "neighbours_2_filter_only": ids(filter(adult, neighbors)),
        "neighbours_2_data_only": [
            (v, users[v][2], users[v][0], users[v][1]) for v in neighbors
        ],
        "neighbours_2_filter_data": ids(filter(adult, neighbors)),
        "pattern_cycle": [(uid, peer) for peer in one
                          if uid in friends.get(peer, ())],
        "pattern_short": ids(one),
        "pattern_long": ids(predecessors),
    }


def check_spec(name, rows):
    if name in LIMITED:
        return {"count": min(1, len(rows)), "allowed": sorted(x[0] for x in rows)}
    return {"count": len(rows), "digest": digest(rows, name)}


def pagerank(users, friends, updates):
    """Power iteration over the snapshot, independent of both engines."""
    n = len(users)
    scores = dict.fromkeys(users, 1.0 / n)
    for _ in range(updates):
        dangling = sum(scores[v] for v in users if not friends.get(v))
        result = dict.fromkeys(users, (0.15 + 0.85 * dangling) / n)
        for v, peers in friends.items():
            if peers:
                share = 0.85 * scores[v] / len(peers)
                for w in peers:
                    result[w] += share
        scores = result
    return sorted(scores.items())


def prepare_data(source, output, seed_count, cozo_source=None):
    output.mkdir(parents=True, exist_ok=False)
    users, friends, edges = parse_graph(source, output)
    age_counts = Counter(age for _, _, age in users.values())
    aggregates = {
        "aggregation_group": list(age_counts.items()),
        "aggregation_count": [(len(users), len(users))],
        "aggregation_filter": [(age, n) for age, n in age_counts.items()
                               if (age or 0) >= 18],
        "aggregation_min_max": [(min(users), max(users), sum(users) / len(users))],
    }
    cases = [{"name": name, **check_spec(name, rows)}
             for name, rows in aggregates.items()]
    seeds = random.Random(396).sample(sorted(users), seed_count)
    for uid in seeds:
        for name, rows in expected_reads(users, friends, uid).items():
            cases.append({"name": name, "id": uid, **check_spec(name, rows)})
    order = []
    for seed in (396, 397, 398):
        indices = list(range(len(cases)))
        random.Random(seed).shuffle(indices)
        order.append(indices)
    manifest = {"vertices": len(users), "edges": edges, "cases": cases,
                "order": order}
    if cozo_source:
        manifest["queries"] = source_queries(cozo_source)
    else:
        manifest["pagerank"] = pagerank(users, friends, 5)
    (output / "cases.json").write_text(json.dumps(manifest))
    print(f"Prepared {len(users)} vertices, {edges} edges, {len(cases)} cases.")


def fixture(args):
    """Prepare the same 10k graph for oracle tests and both release JVMs."""
    with tempfile.TemporaryDirectory() as tmp:
        path = os.environ.get("POKEC_SMALL_CYPHER")
        if path:
            source = Path(path)
        else:
            source = Path(tmp) / "pokec_small_import.cypher"
            with urlopen(SMALL_URL, timeout=120) as response:
                source.write_bytes(response.read())
        if hashlib.sha256(source.read_bytes()).hexdigest() != SMALL_SHA256:
            raise ValueError("Unexpected Pokec small snapshot checksum")
        prepare_data(source, args.output, 12)


def prepare(args):
    prepare_data(args.input, args.output, args.seeds, args.source)


def import_tsv(db, dataset):
    db.run_script(
        """{:create user {uid: Int => cmpl_pct: Int, gender: String?, age: Int?}}
           {:create friends {fr: Int, to: Int}}
           {:create friends.rev {to: Int, fr: Int}}""", {}, False)
    for name in ("users", "friends"):
        with (dataset / f"{name}.tsv").open() as file:
            rows = csv.reader(file, delimiter="\t")
            while batch := list(islice(rows, 8192)):
                if name == "users":
                    headers = ["uid", "cmpl_pct", "gender", "age"]
                    values = [[int(uid), int(percent), gender or None,
                               int(age) if age else None]
                              for uid, percent, gender, age in batch]
                    db.import_relations({"user": {"headers": headers, "rows": values}})
                else:
                    data = {"headers": ["fr", "to"],
                            "rows": [list(map(int, row)) for row in batch]}
                    db.import_relations({"friends": data, "friends.rev": data})


def matches(case, rows):
    if len(rows) != case["count"]:
        return False
    if "allowed" in case:
        return all(row[0] in case["allowed"] for row in rows)
    return digest(rows, case["name"]) == case["digest"]


def cozo(args):
    from cozo_embedded import CozoDbPy

    manifest = json.loads((args.dataset / "cases.json").read_text())
    if not args.store.exists():
        db = CozoDbPy("rocksdb", str(args.store), "")
        try:
            import_tsv(db, args.dataset)
        finally:
            db.close()
    db = CozoDbPy("rocksdb", str(args.store), "")
    failures = 0
    try:
        for pass_id, indices in enumerate(manifest["order"]):
            for index in indices:
                case = manifest["cases"][index]
                query = manifest["queries"][case["name"]] + "\n:timeout 30"
                params = {"id": case["id"]} if "id" in case else {}
                start = time.perf_counter_ns()
                try:
                    rows = db.run_script(query, params, True)["rows"]
                except Exception as error:
                    elapsed = time.perf_counter_ns() - start
                    status = "error"
                    detail = str(error)
                else:
                    elapsed = time.perf_counter_ns() - start
                    status = "ok" if matches(case, rows) else "mismatch"
                    detail = None if status == "ok" else rows[:3]
                failures += status != "ok"
                print(json.dumps({"pass": pass_id, "case": index,
                                  "name": case["name"], "status": status,
                                  "ns": elapsed, "detail": detail}), flush=True)
    finally:
        db.close()
    return int(bool(failures))


def measured(path):
    result = {}
    with path.open() as file:
        for line in file:
            row = json.loads(line)
            key = row["pass"], row["case"]
            if row["status"] != "ok" or key in result:
                raise ValueError(f"Invalid trial in {path}: {key}")
            result[key] = row
    warmup = {case for phase, case in result if phase == 0}
    expected = {(phase, case) for phase in (0, 1, 2) for case in warmup}
    if not warmup or result.keys() != expected:
        raise ValueError(f"Expected three complete passes in {path}")
    return {key: row for key, row in result.items() if key[0] != 0}


def compare(args):
    arms = [measured(path) for path in (args.cozo, args.datalevin)]
    if not arms[0] or arms[0].keys() != arms[1].keys():
        raise ValueError("Expected the same measured cases on both engines")
    if any(a["name"] != arms[1][key]["name"] for key, a in arms[0].items()):
        raise ValueError("Query names differ across the paired cases")
    print("Query                         Cozo ms   Datalevin ms")
    for name in sorted({row["name"] for row in arms[0].values()}):
        medians = [statistics.median(row["ns"] / 1e6 for row in arm.values()
                                     if row["name"] == name) for arm in arms]
        print(f"{name:<29} {medians[0]:7.3f}        {medians[1]:7.3f}")
    totals = [sum(row["ns"] for row in arm.values()) / 1e9 for arm in arms]
    print(f"{len(arms[0])} timed calls, {totals[0]:.3f} s and {totals[1]:.3f} s total")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    prep = sub.add_parser("prepare")
    prep.add_argument("input", type=Path)
    prep.add_argument("source", type=Path, help="Upstream pokec.rs at v0.7.6")
    prep.add_argument("output", type=Path)
    prep.add_argument("--seeds", type=int, default=12)
    test = sub.add_parser("fixture")
    test.add_argument("output", type=Path)
    run = sub.add_parser("cozo")
    run.add_argument("dataset", type=Path)
    run.add_argument("store", type=Path)
    report = sub.add_parser("compare")
    report.add_argument("cozo", type=Path)
    report.add_argument("datalevin", type=Path)
    args = parser.parse_args()
    commands = {"prepare": prepare, "fixture": fixture, "cozo": cozo,
                "compare": compare}
    return commands[args.command](args)


if __name__ == "__main__":
    raise SystemExit(main())
