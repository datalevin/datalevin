"""Offline fixture and reporting checks."""
import json
import tempfile
import unittest
from pathlib import Path

from prepare import (WD_CASES, bind, digest, prepare_snapshot, shape,
                     snapshot_oracle, triples, witnesses)
from report import compare


class FixtureTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_structure_ignores_names_order_and_constants(self):
        ab = triples("?a <urn:p> ?b . ?b <urn:q> <urn:v> .")
        ba = triples("?y <urn:x> <urn:c> . ?z <urn:t> ?y .")
        self.assertEqual(shape(ab), shape(ba))
        self.assertNotEqual(shape(ab), shape([ab[0]]))
        with self.assertRaises(ValueError):
            triples("?s ?p ?o . FILTER (?s)")

    def test_bindings_keep_a_template_together(self):
        graph = self.root / "tiny.nt"
        graph.write_text("<urn:a> <urn:p> <urn:v1> .\n"
                         "<urn:b> <urn:p> <urn:v2> .\n"
                         "<urn:c> <urn:p> <urn:v2> .\n")
        case = dict(id="example", where=triples("?a <urn:p> %v% ."),
                    param="%v%", prefix="<urn:v", split="dev")
        rows = list(bind([case], graph))
        self.assertEqual([r["value"] for r in rows],
                         ["<urn:v1>", "<urn:v2>", "<urn:v1>"])
        self.assertEqual([r["degree"] for r in rows], [1, 2, 1])
        self.assertEqual({r["split"] for r in rows}, {"dev"})

    def test_self_loop(self):
        graph = self.root / "tiny.nt"
        witnesses([dict(where=triples("?a <urn:p> ?a ."))], graph)
        subject, _, obj, _ = graph.read_text().split()
        self.assertEqual(subject, obj)

    def test_nonempty_extremes_are_template_specific(self):
        graph = self.root / "tiny.nt"
        graph.write_text("".join(
            f"<urn:s{i}> <urn:{p}> <urn:v{v}> .\n"
            for p in ["p", "q"] for v in range(1, 5)
            for i in range(v if p == "p" else 5 - v)))
        cases = [dict(id=p, where=triples(f"?a <urn:{p}> %v% ."),
                      param="%v%", prefix="<urn:v") for p in ["p", "q"]]
        matches = {"p": ["<urn:v3>", "<urn:v2>"], "q": ["<urn:v2>"]}
        rows = list(bind(cases, graph, matches))
        self.assertEqual([r["id"] for r in rows],
                         ["p/a", "p/b", "p/a2", "p/match/a", "p/match/b",
                          "p/match/a2", "q/a", "q/b", "q/a2", "q/match"])
        self.assertEqual([r["degree"] for r in rows],
                         [1, 4, 1, 2, 3, 2, 1, 4, 1, 3])
        self.assertEqual([r["value"] for r in rows if r.get("nonempty")],
                         ["<urn:v2>", "<urn:v3>", "<urn:v2>", "<urn:v2>"])
        original = list(bind(cases, graph))
        no_extra = {"p": [], "q": ["<urn:v1>", "<urn:v4>"]}
        self.assertEqual(original, list(bind(cases, graph, no_extra)))

    def test_sequence_report_uses_parameterized_cases(self):
        path = self.root / "manifest.json"
        path.write_text(json.dumps({"cases": [{"id": "C"}, {"id": "S/a",
                                                            "param": "%v%"}]}))
        sample = {"datalevin": 1, "jena": 2}
        data = {"manifest": digest(path), "rounds": 1, "results": [
            {"id": "C", "rows": 1, "samples-ms": [sample]},
            {"id": "S/a", "rows": 2, "samples-ms": [dict(sample, sequence=4)]}
        ]}
        engine, _, rows = compare(self.root, data, sequence=True)
        self.assertEqual(engine, "sequence")
        self.assertEqual(rows, [("S/a", 2, 4, 2, 2, 2)])
        data["results"][1]["samples-ms"] = [sample]
        with self.assertRaises(ValueError):
            compare(self.root, data, sequence=True)

    def test_snapshot_answers_preserve_bags(self):
        case = {"id": "single/37"}
        (self.root / "term-ids.tsv").write_text("200000000\t<urn:b>\n")
        results = self.root / "results"
        results.mkdir()
        rows = [["<urn:b>"], ["<urn:a>"], ["<urn:b>"]]
        (results / "single-37-arq.json").write_text(json.dumps(rows))
        oracle = json.loads(snapshot_oracle(self.root, [case]))
        self.assertEqual(oracle["terms"], [[200000000, "<urn:b>"]])
        self.assertEqual(oracle["answers"], [["single/37", sorted(rows)]])
        with self.assertRaisesRegex(ValueError, "pinned dev"):
            prepare_snapshot(self.root, self.root, [case])
        with self.assertRaisesRegex(ValueError, "preloaded"):
            cases = [{"id": i} for i in WD_CASES]
            prepare_snapshot(self.root, self.root, cases)

    def test_snapshot_report_compares_plan_modes(self):
        path = self.root / "manifest.json"
        path.write_text(json.dumps({"profile": "snapshot",
                                    "cases": [{"id": "single/37"}]}))
        sample = {"datalevin": 2, "fresh": 5}
        row = {"id": "single/37", "rows": 1, "samples-ms": [sample]}
        data = {"manifest": digest(path), "profile": "snapshot",
                "synthetic": False, "rounds": 1, "results": [row]}
        self.assertEqual(compare(self.root, data),
                         ("datalevin", "fresh", [("single/37", 1, 2, 5,
                                                   0.4, -3)]))
        with self.assertRaises(ValueError):
            compare(self.root, dict(data, synthetic=True))
        with self.assertRaises(ValueError):
            compare(self.root, data, sequence=True)
        del sample["fresh"]
        with self.assertRaisesRegex(ValueError, "Missing fresh"):
            compare(self.root, data)

    def test_incomplete_comparison(self):
        path = self.root / "manifest.json"
        path.write_text(json.dumps({"cases": [{"id": "test"}]}))
        row = {"id": "test", "rows": 1,
               "samples-ms": [{"datalevin": 3, "jena": 2}]}
        data = {"manifest": digest(path), "rounds": 1, "results": [row]}
        self.assertEqual(compare(self.root, data)[2][0][-2:], (1.5, 1))
        with self.assertRaises(ValueError):
            compare(self.root, dict(data, rounds=2))
        for rows in ([], [row, row], [dict(row, failure="timeout")],
                     [dict(row, id="other")],
                     [dict(row, **{"samples-ms": []})]):
            with self.assertRaises(ValueError):
                compare(self.root, dict(data, results=rows))


if __name__ == "__main__":
    unittest.main()
