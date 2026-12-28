"""Summarize a complete comparison, retaining the sign of every gap."""
import argparse
import csv
import json
import math
import sys
from pathlib import Path
from statistics import median

from prepare import digest


def compare(directory, report, fresh=False, sequence=False):
    path = directory / "manifest.json"
    manifest = json.loads(path.read_text())
    cases = manifest["cases"]
    snapshot = manifest.get("profile") == "snapshot"
    ids = [case["id"] for case in cases]
    rows = report["results"]
    if (not ids or len(ids) != len(set(ids))
            or report["manifest"] != digest(path)
            or ids != [r["id"] for r in rows]):
        raise ValueError("Wrong manifest or incomplete comparison")
    if any("failure" in r for r in rows):
        raise ValueError("Report includes failed queries")
    first = rows[0].get("samples-ms")
    if not first or len(first) != report["rounds"]:
        raise ValueError("Expected all timed rounds")
    remote = "virtuoso" in first[0]
    if snapshot and (remote or sequence or fresh
                     or report.get("profile") != "snapshot"
                     or report.get("synthetic") is not False):
        raise ValueError("Snapshot reports compare shared and fresh plans")
    if remote and (fresh or sequence):
        raise ValueError("Plan cache modes require an embedded comparison")
    peer = "fresh" if snapshot else "virtuoso" if remote else "jena"
    engine = "remote" if remote else "fresh" if fresh else "datalevin"
    if sequence:
        engine = "sequence"

    def latency(samples, key):
        if any(key not in s for s in samples):
            raise ValueError(f"Missing {key} timings")
        values = [s[key] for s in samples]
        if len(values) != len(first) or not all(
                math.isfinite(v) and v > 0 for v in values):
            raise ValueError("Invalid or missing timings")
        return median(values)

    results = []
    for case, row in zip(cases, rows):
        if sequence and "param" not in case:
            continue
        dl = latency(row["samples-ms"], engine)
        other = latency(row["samples-ms"], peer)
        results.append((row["id"], row["rows"], dl, other, dl / other,
                        dl - other))
    if not results:
        raise ValueError("No measurements for the selected mode")
    return engine, peer, results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("report", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--fresh", action="store_true")
    mode.add_argument("--sequence", action="store_true")
    parser.add_argument("--ratio", action="store_true")
    args = parser.parse_args()
    data = json.loads(args.report.read_text())
    engine, peer, rows = compare(args.directory, data, args.fresh,
                                 args.sequence)
    wins = sum(row[-1] < 0 for row in rows)
    ties = sum(row[-1] == 0 for row in rows)
    print(data["suite"], data["split"], "synthetic" if data["synthetic"]
          else data["profile"], len(rows), "cases,", wins, "wins,", ties,
          "ties,", len(rows) - wins - ties, "losses", file=sys.stderr)
    for label, col in [(engine, 2), (peer, 3)]:
        total = sum(row[col] for row in rows)
        print(f"{label} sum of medians {total:.3f} ms", file=sys.stderr)
    ratio = median(row[4] for row in rows)
    print(f"median per-case latency ratio {ratio:.3f}x", file=sys.stderr)
    writer = csv.writer(sys.stdout)
    writer.writerow(["id", "rows", f"{engine}_ms", f"{peer}_ms",
                     "latency_ratio", "extra_ms"])
    writer.writerows(sorted(rows, key=lambda r: r[4 if args.ratio else 5],
                            reverse=True))
