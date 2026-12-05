import tempfile
from pathlib import Path
import unittest

from compare import TS_MODES, check_ts_sidecars, compare_artifacts, comparison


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

    def test_required_exact_core_artifacts(self):
        with tempfile.TemporaryDirectory() as state:
            base, candidate = Path(state) / "base", Path(state) / "candidate"
            base.mkdir()
            candidate.mkdir()
            (base / "statistics.json").write_bytes(b'{"count":1}\n')
            (candidate / "statistics.json").write_bytes(b'{"count":1,"extra":true}\n')
            rows = compare_artifacts(base, candidate, required=("orders.txt", "statistics.json"), exact=True)
            self.assertEqual([row["status"] for row in rows], ["changed", "changed"])
            self.assertEqual(rows[0]["detail"], "missing required file")

    def test_enabled_sidecars_are_required_and_validate_event_kinds(self):
        with tempfile.TemporaryDirectory() as state:
            folder = Path(state)
            signals = folder / "signals.jsonl"
            lifecycle = folder / "order-lifecycle.jsonl"
            expected = (signals.name, lifecycle.name)
            signals.write_bytes(b'{"version":1}\n{"kind":"signal"}\n{"kind":"fill"}\n')
            lifecycle.write_bytes(b'{"kind":"entry_created"}\n')
            self.assertEqual([row["status"] for row in check_ts_sidecars(folder, expected)], ["verified", "changed"])
            lifecycle.write_bytes(b'{"kind":"entry_created"}\n{"kind":"entry_filled"}\n{"kind":"exit_filled"}\n')
            self.assertEqual([row["status"] for row in check_ts_sidecars(folder, expected)], ["verified", "verified"])
            self.assertEqual([row["status"] for row in check_ts_sidecars(folder, ())], ["changed", "changed"])
            signals.unlink()
            self.assertEqual(check_ts_sidecars(folder, expected)[0]["detail"], "missing required sidecar")

    def test_enabled_operation_reports_absolute_cost_and_control_delta(self):
        samples = {"baseline": {}, "candidate": {
            ("FactorHubPoll", "ns/op"): [100, 110],
            ("FactorHubTargets", "ns/op"): [160, 170],
        }}
        row = comparison(samples)[1]
        self.assertEqual(row["status"], "absolute")
        self.assertEqual(row["candidate_control_workload"], "FactorHubPoll")
        self.assertEqual(row["candidate_control_delta"], 60)

    def test_timeseries_modes_use_the_baseline_gate(self):
        samples = {
            "baseline": {("timeseries", "wall_ms"): [100]},
            "candidate": {(name, "wall_ms"): [106] for name in ("timeseries", *TS_MODES)},
        }
        for row in comparison(samples):
            self.assertEqual(row["baseline_workload"], "timeseries")
            self.assertEqual(row["status"], "regression")
        samples["baseline"].clear()
        self.assertTrue(all(row["status"] == "missing" for row in comparison(samples)
                            if row["workload"] in TS_MODES))


if __name__ == "__main__":
    unittest.main()
