"""Run a single-prefix intervention in a temporary copy of the join estimator."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile

source = Path("src/datalevin/query/optimizer/plan_build/join.clj")
target = """[raw (if (= :ref (:type link)) n
                 (multi-key-result-size db link-e link prev-plan new-base-plan n))]"""
with tempfile.TemporaryDirectory() as tmp:
    overlay = Path(tmp) / source.relative_to("src")
    overlay.parent.mkdir(parents=True)
    text = source.read_text()
    assert text.count(target) == 1
    overlay.write_text(text.replace(target,
        "(or (when-let [correct (db/runtime-opt db ::correct-prefix)] (correct prev-plan link))\n"
        "            " + target + ")"))
    paths = " ".join(map(json.dumps, [tmp, "benchmarks/JOB-bench/src", "benchmarks/histogram-baseline"]))
    subprocess.run(["clj", "-J-Xmx8g", "-Sdeps", "{:aliases {:job {:extra-paths [" + paths +
                    "]}}}", "-M:dev:job", "benchmarks/histogram-baseline/inject_job.clj",
                    *sys.argv[1:]], check=True)
