"""Compare Datalevin benchmark cases in separate JVMs on the release host."""
import argparse
import json
import math
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
DRIVER = ROOT / "script" / "release_bench.clj"
# The verification scripts supply their generated SF1 stores to the last three.
SUITES = {
    "math": "math-bench",
    "job": "JOB-bench",
    "ldbc": "LDBC-SNB-bench",
    "openrulebench": "openrulebench",
    "idoc": "idoc-bench",
    "write": "write-bench",
    "ycsb": "ycsb-bench",
    "tpcc": "tpcc-bench",
    "tpch": "tpch-bench",
    "jcch": "tpch-bench",
    "dsb": "tpcds-bench",
    "stats": "tpcds-bench",
}
THRESHOLD = 1.25


def compare(baseline, candidate):
    if not baseline or baseline.keys() != candidate.keys():
        difference = sorted(baseline.keys() ^ candidate.keys())
        raise ValueError(f"incomplete benchmark coverage: {difference}")
    failures = []
    for case in sorted(baseline):
        before, after = baseline[case], candidate[case]
        if any(not math.isfinite(v) or v <= 0 for v in (before, after)):
            raise ValueError(f"{case}: invalid measurements {before}, {after}")
        unit = case.rsplit("/", 1)[-1]
        if unit == "ms":
            ratio = after / before
        elif unit in ("ops-per-sec", "tpmC"):
            ratio = before / after
        else:
            raise ValueError(f"{case}: unknown measurement unit")
        if ratio >= THRESHOLD:
            failures.append(f"{case}: {before:g} -> {after:g} ({ratio:.3f}x)")
    return failures


def measure(suite, version, scratch, inputs):
    cwd = ROOT / "benchmarks" / SUITES[suite]
    coord = (f'{{:mvn/version "{version}"}}' if version
             else '{:local/root "../.."}')
    # The candidate's suite and fixture are identical in both JVMs. In
    # particular, never put the candidate's engine source on the baseline path.
    paths = ' :extra-paths ["../stats-ceb/src"]' if suite == "stats" else ""
    deps = ('{:aliases {:release-perf {:extra-deps {datalevin/datalevin '
            + coord + '} :override-deps {datalevin/datalevin ' + coord + '}'
            + paths + '}}}')
    cmd = ["clojure", "-J-Xmx8g", "-J-Dclojure.compiler.direct-linking=true",
           "-J--add-opens=java.base/java.nio=ALL-UNNAMED",
           "-J--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
           "-J--add-opens=java.base/java.lang=ALL-UNNAMED",
           "-J--add-opens=java.base/java.util=ALL-UNNAMED",
           "-J--enable-native-access=ALL-UNNAMED", "-Sdeps", deps]
    scratch.mkdir()
    if inputs:
        source, *rest = inputs
        if not (source / "data.mdb").is_file():
            raise ValueError(f"{suite}: missing benchmark database {source}")
        # Each engine opens its own copy. LMDB can write metadata on open.
        destination = scratch / "store"
        if sys.platform == "darwin":
            subprocess.run(["cp", "-Rc", source, destination], check=True)
        else:
            shutil.copytree(source, destination)
        inputs = [destination, *rest]
    if suite == "tpcc":
        opts = json.dumps(str(scratch / "db"))
        subprocess.run(cmd + ["-X:datalevin-db:release-perf", ":dir", opts,
                              ":mapsize", "10000"], cwd=cwd, check=True)
    subprocess.run(cmd + ["-M:release-perf", str(DRIVER), suite, str(scratch),
                          *map(str, inputs)], cwd=cwd, check=True)
    return json.loads((scratch / "metrics.json").read_text())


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
        inputs = [p.resolve() for p in args.fixtures]
        if args.suite in ("job", "ldbc", "tpch"):
            cwd = ROOT / "benchmarks" / SUITES[args.suite]
            inputs = [cwd / ("db/ldbc-snb" if args.suite == "ldbc" else "db")]
        elif len(inputs) != (2 if args.suite in ("jcch", "stats", "dsb") else 0):
            parser.error("expected the suite's database and data directories")
        print(f"Comparing {args.suite} with {args.baseline}", flush=True)
        baseline = measure(args.suite, args.baseline, root / "baseline", inputs)
        candidate = measure(args.suite, None, root / "candidate", inputs)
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
