import tempfile
from pathlib import Path
import unittest

from compare import compare_artifacts, comparison


class GateTest(unittest.TestCase):
    def test_threshold_and_missing_metrics(self):
        unit = "ns/bar"
        samples = {
            "baseline": {("LiveNoSubscriber", unit): [100] * 5, ("RemoteAudit", "ns/op"): [50] * 5},
            "candidate": {("LiveNoSubscriber", unit): [105] * 5, ("LiveSubscribed", unit): [106] * 5},
        }
        rows = {row["workload"]: row for row in comparison(samples)}
        self.assertEqual(rows["LiveNoSubscriber"]["status"], "pass")
        self.assertEqual(rows["LiveSubscribed"]["status"], "regression")
        self.assertEqual(rows["LiveSubscribed"]["baseline_workload"], "LiveNoSubscriber")
        self.assertEqual(rows["RemoteAudit"]["status"], "missing")

    def test_additive_json_and_exact_existing_bytes(self):
        with tempfile.TemporaryDirectory() as state:
            base, candidate = Path(state) / "base", Path(state) / "candidate"
            base.mkdir()
            candidate.mkdir()
            (base / "orders.jsonl").write_bytes(b'{"items":[{"id":1}],"cash":12}\n')
            (candidate / "new.json").write_bytes(b"{}\n")
            checks = {
                b'{"items":[{"id":1}],"cash":12}\n': "identical",
                b'{"items":[{"id":1,"tag":"buy"}],"cash":12,"extra":false}\n': "added fields",
                b'{"items":[{"id":1.0,"tag":"buy"}],"cash":12}\n': "changed",
                b'{"items":[{"id":1,"id":1}],"cash":12}\n': "changed",
                b'{"items":[],"cash":12,"extra":false}\n': "changed",
                b'{"items":[{"id":1}],"cash":12,"extra":false}': "changed",
                b'{"cash":12,"items":[{"id":1}],"extra":false}\n': "changed",
                b'{"items":[{"id":1}],"cash":12, "extra":false}\n': "changed",
                b'{"items":[{"id":1}],"cash":12}\n{}\n': "changed",
            }
            for data, expected in checks.items():
                with self.subTest(data=data):
                    (candidate / "orders.jsonl").write_bytes(data)
                    rows = {row["file"]: row["status"] for row in compare_artifacts(base, candidate)}
                    self.assertEqual(rows, {"new.json": "added", "orders.jsonl": expected})
            (candidate / "orders.jsonl").unlink()
            self.assertEqual(compare_artifacts(base, candidate)[1]["status"], "changed")


if __name__ == "__main__":
    unittest.main()
