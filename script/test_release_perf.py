"""Exercise the release boundary on individual latency and throughput cases."""
from pathlib import Path
import runpy
import unittest

driver = runpy.run_path(str(Path(__file__).with_name("release-perf.py")))
compare = driver["compare"]


class ReleasePerformanceTest(unittest.TestCase):
    def test_pokec_baselines(self):
        mode = driver["pokec_mode"]
        self.assertEqual(mode("1.2.9"), "ordinary")
        self.assertEqual(mode("1.2.12"), "ordinary")
        self.assertEqual(mode("1.2.13"), "heads")
        self.assertEqual(mode("1.3.0"), "heads")

    def test_inclusive_cutoff_per_case(self):
        baseline = {"q1/ms": 100, "q2/ms": 100, "kv/ops-per-sec": 100}
        candidate = {"q1/ms": 125, "q2/ms": 1, "kv/ops-per-sec": 80}
        failures = compare(baseline, candidate)
        self.assertEqual([s.split(":")[0] for s in failures],
                         ["kv/ops-per-sec", "q1/ms"])
        self.assertTrue(all("1.250x" in s for s in failures))

    def test_below_cutoff_and_improvements_pass(self):
        before = {"q1/ms": 100, "q2/ms": 100, "kv/ops-per-sec": 100,
                  "order/tpmC": 100}
        after = {"q1/ms": 124.99, "q2/ms": 10, "kv/ops-per-sec": 80.01,
                 "order/tpmC": 150}
        self.assertEqual(compare(before, after), [])

    def test_fractional_latency_at_cutoff(self):
        self.assertEqual(len(compare({"q4/ms": 0.56}, {"q4/ms": 0.7})), 1)

    def test_unusable_measurements_block(self):
        valid = {"q1/ms": 1}
        for suspect in ({}, {"q2/ms": 1}, {"q1/ms": 0}, {"q1/ms": -1},
                        {"q1/ms": float("nan")}, {"q1/ms": float("inf")}):
            with self.subTest(suspect=suspect):
                with self.assertRaises(ValueError):
                    compare(valid, suspect)
                with self.assertRaises(ValueError):
                    compare(suspect, valid)
        with self.assertRaises(ValueError):
            compare({}, {})
        with self.assertRaises(ValueError):
            compare({"q1/count": 1}, {"q1/count": 2})


if __name__ == "__main__":
    unittest.main()
