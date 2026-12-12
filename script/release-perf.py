"""Compare each Datalevin case with the previous release on the same host.

Run e.g. python3 script/release-perf.py 1.2.11 math from the checkout.
Latency is candidate/baseline. Rates are baseline/candidate.
"""
import argparse
from decimal import Decimal
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
DRIVER = ROOT / "script" / "release_bench.clj"
# Benchmark project and minimum number of per-case measurements.
SUITES = {
    "math": ("math-bench", 4),
    "job": ("JOB-bench", 113),
    "ldbc": ("LDBC-SNB-bench", 21),
    "openrulebench": ("openrulebench", 5),
    "pokec": ("Pokec-bench", 24),
    "temporel": ("temporel-bench", 8),
    "idoc": ("idoc-bench", 20),
    "write": ("write-bench", 22),
    "ycsb": ("ycsb-bench", 96),
    "tpcc": ("tpcc-bench", 6),
    "tpch": ("tpch-bench", 22),
    "jcch": ("tpch-bench", 22),
    "dsb": ("tpcds-bench", 480),
    "stats": ("tpcds-bench", 146),
}
THRESHOLD = Decimal("1.25")


def compare(baseline, candidate):
    if not baseline or baseline.keys() != candidate.keys():
        difference = sorted(baseline.keys() ^ candidate.keys())
        raise ValueError(f"incomplete benchmark coverage: {difference}")
    failures = []
    for case in sorted(baseline):
        before, after = baseline[case], candidate[case]
        if any(type(v) not in (int, float) or not math.isfinite(v) or v <= 0
               for v in (before, after)):
            raise ValueError(f"{case}: invalid measurements {before}, {after}")
        before, after = Decimal(str(before)), Decimal(str(after))
        unit = case.rsplit("/", 1)[-1]
        if unit == "ms":
            numerator, denominator = after, before
        elif unit in ("ops-per-sec", "tpmC"):
            numerator, denominator = before, after
        else:
            raise ValueError(f"{case}: unknown measurement unit")
        if numerator >= THRESHOLD * denominator:
            ratio = numerator / denominator
            failures.append(f"{case}: {before:g} -> {after:g} ({ratio:.3f}x)")
    return failures


def copy_store(source, destination):
    if not (source / "data.mdb").is_file():
        raise ValueError(f"missing benchmark database {source}")
    if sys.platform == "darwin":
        subprocess.run(["cp", "-Rc", source, destination], check=True)
    else:
        shutil.copytree(source, destination)
    # Each copy has its own process locks and LMDB reader table.
    (destination / "lock.mdb").unlink(missing_ok=True)
    (destination / "write-protocol.lock").unlink(missing_ok=True)


def measure(suite, version, scratch, inputs):
    cwd = ROOT / "benchmarks" / SUITES[suite][0]
    coord = (f'{{:mvn/version "{version}"}}' if version
             else '{:local/root "../.."}')
    # The candidate's suite and fixture are identical in both JVMs. In
    # particular, never put the candidate's engine source on the baseline path.
    dep_map = '{datalevin/datalevin ' + coord + '}'
    deps = ('{:aliases {:release-perf {:extra-deps ' + dep_map
            + ' :override-deps ' + dep_map + '}}}')
    cmd = ["clojure", "-J-Xmx8g", "-J-Dclojure.compiler.direct-linking=true",
           "-J--add-opens=java.base/java.nio=ALL-UNNAMED",
           "-J--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
           "-J--add-opens=java.base/java.lang=ALL-UNNAMED",
           "-J--add-opens=java.base/java.util=ALL-UNNAMED",
           "-J--enable-native-access=ALL-UNNAMED", "-Sdeps", deps]
    if version:
        cmd.insert(1, f"-J-Ddatalevin.release.baseline={version}")
    if suite == "tpcc":
        opts = json.dumps(str(scratch / "db"))
        subprocess.run(cmd + ["-X:datalevin-db:release-perf", ":dir", opts,
                              ":mapsize", "10000"], cwd=cwd, check=True,
                       timeout=7200)
    print(f"Measuring {suite} ({version or 'checkout'})", flush=True)
    driver = scratch.parent / DRIVER.name
    subprocess.run(cmd + ["-M:release-perf", str(driver), suite, str(scratch),
                          *map(str, inputs)], cwd=cwd, check=True, timeout=7200)
    metrics = json.loads((scratch / "metrics.json").read_text())
    if len(metrics) < SUITES[suite][1]:
        raise ValueError(f"{suite}: incomplete report ({len(metrics)} metrics)")
    return metrics


def rule_mode(baseline):
    # Both JVMs must run the same queries. Aggregate heads came after 1.2.12.
    version = tuple(map(int, baseline.split(".")))
    return "ordinary" if version <= (1, 2, 12) else "heads"


def pokec_inputs(root, baseline):
    dataset = root / "pokec"
    cwd = ROOT / "benchmarks" / SUITES["pokec"][0]
    subprocess.run([sys.executable, "-B", "pokec.py", "fixture", dataset],
                   cwd=cwd, check=True, timeout=300)
    mode = rule_mode(baseline)
    if mode == "ordinary":
        print("Pokec: aggregate heads are oracle-only for this baseline",
              flush=True)
    return [dataset, mode]


def uniform_tpch_store(root, cwd):
    store = cwd / "db"
    if (store / "data.mdb").is_file():
        return store
    # JCC-H generates a skewed fixture. Uniform TPC-H uses its own SF1 data.
    data = root / "uniform"
    store = root / "tpch-db"
    env = dict(os.environ, TPCH_WORKLOAD="tpch", TPCH_DATA_DIR=str(data))
    subprocess.run(["scripts/generate-data.sh", "1"], cwd=cwd, env=env,
                   check=True, timeout=7200)
    subprocess.run(["clojure", "-J-Xmx8g", "-X:datalevin-db",
                    ":workload", ":tpch", ":dir", json.dumps(str(store)),
                    ":data-dir", json.dumps(str(data))], cwd=cwd, env=env,
                   check=True, timeout=7200)
    return store


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", help="published Datalevin version")
    parser.add_argument("suite", choices=SUITES)
    parser.add_argument("fixtures", nargs="*", type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"\d+\.\d+\.\d+", args.baseline):
        parser.error("expected a numeric release version")
    with tempfile.TemporaryDirectory(prefix="datalevin-release-perf-") as tmp:
        root = Path(tmp)
        shutil.copyfile(DRIVER, root / DRIVER.name)
        generated = args.suite in ("jcch", "stats", "dsb")
        if len(args.fixtures) != (2 if generated else 0):
            parser.error("generated workloads need database and data paths")
        inputs = [p.resolve() for p in args.fixtures]
        if args.suite in ("job", "ldbc", "tpch"):
            cwd = ROOT / "benchmarks" / SUITES[args.suite][0]
            if args.suite == "tpch":
                inputs = [uniform_tpch_store(root, cwd)]
            else:
                store = "db/ldbc-snb" if args.suite == "ldbc" else "db"
                inputs = [cwd / store]
        print(f"Comparing {args.suite} with {args.baseline}", flush=True)
        base_dir, next_dir = root / "baseline", root / "candidate"
        base_dir.mkdir()
        next_dir.mkdir()
        base_inputs = next_inputs = inputs
        if args.suite == "pokec":
            base_inputs = next_inputs = pokec_inputs(root, args.baseline)
        elif args.suite == "temporel":
            mode = rule_mode(args.baseline)
            if mode == "ordinary":
                print("Temporel: K-means is oracle-only for this baseline",
                      flush=True)
            base_inputs = next_inputs = [mode]
        elif inputs:
            source, *data = inputs
            first, second = base_dir / "store", next_dir / "store"
            copy_store(source, first)
            copy_store(first, second)
            base_inputs, next_inputs = [first, *data], [second, *data]
        baseline = measure(args.suite, args.baseline, base_dir, base_inputs)
        candidate = measure(args.suite, None, next_dir, next_inputs)
        failures = compare(baseline, candidate)
        if failures:
            print(f"{args.suite}: release blocked at {THRESHOLD}x slowdown",
                  file=sys.stderr)
            print(*failures, sep="\n", file=sys.stderr)
            return 1
        print(f"{args.suite}: {len(baseline)} performance checks passed")
        return 0


if __name__ == "__main__":
    sys.exit(main())
