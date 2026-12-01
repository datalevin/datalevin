"""Summarize independent paired JOB replays, including right-censored latencies."""
import argparse
import csv
import gzip
import json
import math
import random
import re
import statistics
from collections import Counter, defaultdict
from pathlib import Path

ARMS = ("native", "histogram", "exact-one-hop", "exact-synopsis", "histogram-one-hop")
METRICS = ("execution", "total")
LIMIT = 8000


def read_pass(path):
    rows = defaultdict(dict)
    data = gzip.decompress(path.read_bytes()).decode() if path.suffix == ".gz" else path.read_text()
    for line in data.splitlines():
        row = json.loads(line)
        query, arm = row["id"], row["arm"]
        assert arm not in rows[query]
        assert row["status"] in {"ok", "timeout", "planning-timeout"}
        rows[query][arm] = row
    assert len(rows) == 113 and all(set(a) == set(ARMS) for a in rows.values())
    return rows


def interval(row, metric):
    if row["status"] == "planning-timeout":
        return (LIMIT if metric == "total" else 0), math.inf
    planning = row["planning-ms"] if metric == "total" else 0
    lower = planning + row["ms"]
    return lower, lower if row["status"] == "ok" else math.inf


def explained(row, materialization=True):
    if "stages" not in row:
        return None

    def step(item):
        description, output, cached, *children = item
        return [description, output, cached if materialization else None,
                [[step(t) for t in group] for group in children]]

    shape = [[[step(t) for t in s["steps"]] for s in component] for component in row["stages"]]
    names = {}
    return re.sub(r"\?blank[0-9]+", lambda m: names.setdefault(m[0], f"?blank#{len(names)}"),
                  json.dumps(shape))


def score(rows, arm, metric):
    return score_bounds({k: interval(v, metric) for k, v in rows.items()}, arm)


def score_bounds(bounds, arm):
    best_lo = min(v[0] for v in bounds.values())
    best_hi = min(v[1] for v in bounds.values())
    lo, hi = bounds[arm]
    if lo >= 10 * best_hi and math.isfinite(best_hi):
        return "hit"
    if hi < 10 * best_lo:
        return "clear"
    return "unknown"


def paired_class(native, histogram):
    if "unknown" in (native, histogram):
        return "unresolved"
    return {("hit", "hit"): "shared", ("hit", "clear"): "native-only",
            ("clear", "hit"): "histogram-only", ("clear", "clear"): "neither"}[native, histogram]


def table(path, rows):
    with path.open("w") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def balanced_replays(path, dest):
    if not path:
        return {}
    data = gzip.decompress(path.read_bytes()).decode() if path.suffix == ".gz" else path.read_text()
    groups = defaultdict(lambda: defaultdict(dict))
    for line in data.splitlines():
        row = json.loads(line)
        rounds = groups[row["id"]][row["arm"]]
        assert row["pass"] not in rounds and row["seed"] == 396
        rounds[row["pass"]] = row
    scores, summary = {}, []
    for query, arms in groups.items():
        assert set(arms) == set(ARMS)
        assert all(set(rounds) == set(range(6)) for rounds in arms.values())
        scores[query] = {}
        for metric in METRICS:
            bounds = {}
            for arm, rounds in arms.items():
                times = [interval(rounds[i], metric) for i in range(1, 6)]
                bounds[arm] = tuple(statistics.median(b[j] for b in times) for j in range(2))
            scores[query][metric] = {arm: score_bounds(bounds, arm) for arm in ARMS}
            for arm, (lo, hi) in bounds.items():
                summary.append(dict(query=query, family=int(query[:-1]), arm=arm, metric=metric,
                                    median_ms_lower=round(lo, 4), median_ms_upper=round(hi, 4),
                                    classification=scores[query][metric][arm]))
    table(dest / "balanced.csv", sorted(summary, key=lambda x: (x["family"], x["query"], x["metric"], x["arm"])))
    return scores


def analyze(files, dest, alternate=None, balanced=None):
    passes = [read_pass(path) for path in files]
    assert len(passes) == 2 and all(p.keys() == passes[0].keys() for p in passes)
    assert [{r["seed"] for q in p.values() for r in q.values()} for p in passes] == [{396}, {396}]
    sensitivity = read_pass(alternate) if alternate else None
    if sensitivity:
        assert sensitivity.keys() == passes[0].keys()
        assert {r["seed"] for q in sensitivity.values() for r in q.values()} == {397}
    dest.mkdir(parents=True, exist_ok=True)
    warm = balanced_replays(balanced, dest)
    if balanced:
        flagged = {q for p in passes for q, rows in p.items() for metric in METRICS
                   for arm in ("native", "histogram") if score(rows, arm, metric) != "clear"}
        assert set(warm) == flagged
    bindings, families, runs = [], defaultdict(list), []
    for query in sorted(passes[0], key=lambda q: (int(q[:-1]), q[-1])):
        binding = {"query": query, "family": int(query[:-1])}
        for p in passes + ([sensitivity] if sensitivity else []):
            rows = p[query]
            for arm in ARMS:
                row = rows[arm]
                run = dict(query=query, family=binding["family"], arm=arm, seed=row["seed"],
                           replay=row["pass"], status=row["status"], plan=row.get("plan", ""))
                run.update(planning_ms=round(row["planning-ms"], 4),
                           execution_ms=row.get("ms", ""), wall_ms=row.get("wall-ms", ""))
                for metric in METRICS:
                    run[metric + "_classification"] = score(rows, arm, metric)
                runs.append(run)
        for metric in METRICS:
            scores = {}
            for arm in ARMS:
                statuses = [score(p[query], arm, metric) for p in passes]
                scores[arm] = statuses[0] if statuses[0] == statuses[1] else "unknown"
                binding[metric + "_" + arm] = scores[arm]
                if sensitivity:
                    binding[metric + "_seed397_" + arm] = score(sensitivity[query], arm, metric)
            binding[metric + "_class"] = paired_class(scores["native"], scores["histogram"])
            if balanced:
                supported = {}
                for arm in ("native", "histogram"):
                    status = scores[arm]
                    if query in warm and warm[query][metric][arm] != status:
                        status = "unknown"
                    supported[arm] = status
                    binding[metric + "_supported_" + arm] = status
                binding[metric + "_supported_class"] = paired_class(supported["native"], supported["histogram"])
            for lhs, rhs in [("histogram", "native"), ("native", "histogram")]:
                def bounds(p):
                    x, y = interval(p[query][lhs], metric), interval(p[query][rhs], metric)
                    return (x[0] / y[1] if y[1] else 0,
                            x[1] / y[0] if y[0] else math.inf)
                pairs = [bounds(p) for p in passes]
                binding[f"{metric}_{lhs}_vs_{rhs}"] = (
                    "hit" if all(lo >= 10 for lo, hi in pairs) else
                    "clear" if all(hi < 10 for lo, hi in pairs) else "unknown")
        signatures = [{explained(r) for r in p[query].values()} for p in passes]
        binding["all_same_explained_plan"] = all(len(s) == 1 and None not in s for s in signatures)
        for materialized, field in [(True, "same_explained_plan"), (False, "same_operator_order")]:
            binding["native_histogram_" + field] = all(
                explained(p[query]["native"], materialized) == explained(p[query]["histogram"], materialized)
                and p[query]["native"].get("plan") is not None for p in passes)
        for arm in ("native", "histogram"):
            for i, p in enumerate(passes, 1):
                rows = p[query]
                best = min(interval(r, "execution")[1] for r in rows.values())
                lo = interval(rows[arm], "execution")[0]
                binding[f"{arm}_ratio_lower_{i}"] = round(lo / best, 3) if math.isfinite(best) else ""
                binding[f"{arm}_added_ms_lower_{i}"] = round(lo - best, 3) if math.isfinite(best) else ""
        bindings.append(binding)
        families[binding["family"]].append(binding)
    assert len(families) == 33
    table(dest / "bindings.csv", bindings)
    table(dest / "trials.csv", runs)
    by_family = []
    for family, cases in sorted(families.items()):
        row = {"family": family, "bindings": len(cases)}
        for metric in METRICS:
            counts = Counter(b[metric + "_class"] for b in cases)
            row.update({metric + "_" + k: counts[k] for k in
                        ("shared", "native-only", "histogram-only", "neither", "unresolved")})
            if balanced:
                supported = Counter(b[metric + "_supported_class"] for b in cases)
                row.update({metric + "_supported_" + k: supported[k] for k in
                            ("shared", "native-only", "histogram-only", "neither", "unresolved")})
        by_family.append(row)
    table(dest / "families.csv", by_family)
    arm_summary = []
    for arm in ARMS:
        rows = [p[q][arm] for p in passes for q in p]
        item = dict(arm=arm, trials=len(rows), timeouts=sum(r["status"] != "ok" for r in rows),
                    median_planning_ms=round(statistics.median(r["planning-ms"] for r in rows), 3))
        for metric in METRICS:
            bounds = [interval(r, metric) for r in rows]
            for side, i in [("lower", 0), ("upper", 1)]:
                item[f"median_{metric}_ms_{side}"] = round(statistics.median(b[i] for b in bounds), 3)
            for value in ["hit", "clear", "unknown"]:
                item[f"{metric}_{value}"] = sum(b[metric + "_" + arm] == value for b in bindings)
        arm_summary.append(item)
    table(dest / "arms.csv", arm_summary)
    for metric in METRICS:
        print(metric, Counter(b[metric + "_class"] for b in bindings))
        if balanced:
            print("with counterbalanced checks", Counter(b[metric + "_supported_class"] for b in bindings))
        for arm in ARMS:
            print(arm, Counter(b[metric + "_" + arm] for b in bindings))
        # Cluster bootstrap of the difference in repeat-confirmed hit fractions.
        # All 113 bindings remain in the denominator. Unresolved aren't confirmed.
        for field in ([metric, metric + "_supported"] if balanced else [metric]):
            groups = [(sum((b[field + "_histogram"] == "hit") -
                           (b[field + "_native"] == "hit") for b in cases), len(cases))
                      for cases in families.values()]
            rng = random.Random(396)
            deltas = []
            for _ in range(10000):
                sample = rng.choices(groups, k=len(groups))
                deltas.append(sum(x for x, _ in sample) / sum(n for _, n in sample))
            deltas.sort()
            print(field, "histogram minus native confirmed rate, 95% family bootstrap",
                  sum(x for x, _ in groups) / len(bindings), deltas[249], deltas[9749])
    print("identical explained plans across all arms",
          sum(b["all_same_explained_plan"] for b in bindings))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("passes", type=Path, nargs=2)
    parser.add_argument("--alternate", type=Path)
    parser.add_argument("--balanced", type=Path)
    args = parser.parse_args()
    analyze(args.passes, args.output, args.alternate, args.balanced)
