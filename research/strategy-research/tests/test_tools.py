import gzip
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS))

import coverage
from random_entry_baseline import Trade, random_entry_test
from run_io import DAY_MS, closed_pnl_attribution


class FillTests(unittest.TestCase):
    def test_closed_pnl_attribution(self):
        self.assertEqual(closed_pnl_attribution([20, -15, 5]), {
            "net_closed_pnl": 10, "largest_winner_pnl": 20,
            "largest_winner_share_of_net_pnl": 2, "closed_pnl_excluding_largest_winner": -10,
        })
        self.assertEqual(closed_pnl_attribution([-10, 5]), {
            "net_closed_pnl": -5, "largest_winner_pnl": 5,
            "largest_winner_share_of_net_pnl": None, "closed_pnl_excluding_largest_winner": -10,
        })
        self.assertEqual(closed_pnl_attribution([]), {
            "net_closed_pnl": 0, "largest_winner_pnl": 0,
            "largest_winner_share_of_net_pnl": None, "closed_pnl_excluding_largest_winner": 0,
        })


    def test_completed_trial_with_compressed_orders(self):
        with TemporaryDirectory() as directory:
            run = Path(directory)
            (run / "trials").mkdir()
            result = run / "workspace/data/backtest/a123456789_probe"
            result.mkdir(parents=True)
            (run / "trials/probe.json").write_text(json.dumps({
                "id": "probe", "phase": "probe", "task_id": 1,
                "task": {"status": 3, "path": result.name},
                "config": {"run_policy": [{"run_timeframes": ["1h"]}]},
            }), encoding="utf-8")
            (result / "detail.json").write_text(json.dumps({
                "startMS": 0, "endMS": DAY_MS, "ulcerPerformanceIndex": None,
                "totProfitPct": 10, "showDrawDownPct": 1, "totFee": 0,
            }), encoding="utf-8")
            (result / "config.yml").write_text("display_timezone: 'UTC'\n", encoding="utf-8")
            with gzip.open(result / "orders.csv.gz", "wt", encoding="utf-8") as stream:
                stream.write("symbol,entAt,exitAt,entPrice,entAmount,profit\n"
                             "BTC/USDT,1970-01-01 00:00:00,1970-01-01 01:00:00,100,2,10\n")
            command = [sys.executable, "-B", str(SCRIPTS / "verify_fills.py"),
                       str(run), "--primary", "probe"]
            output = subprocess.check_output(command, text=True)
            evidence = json.loads(output)
            summary, = evidence["trials"]
            self.assertEqual(summary["by_symbol"]["BTC/USDT"]["entry_notional"], 200)
            self.assertEqual(summary["largest_winner_share_of_net_pnl"], 1)
            self.assertEqual(evidence["primary"]["examples"][0]["order"]["profit"], "10")

            (result / "config.yml").write_text("display_timezone: Asia/Tokyo\n", encoding="utf-8")
            rejected = subprocess.run(command, capture_output=True, text=True)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertIn("requires display_timezone: UTC", rejected.stderr)


class CoverageTests(unittest.TestCase):
    def test_aggregate_coverage_uses_physical_bars(self):
        with patch.object(coverage, "query", return_value={"complete_bars": 1}) as query:
            self.assertEqual(coverage.coverage(1, "4h", 0, DAY_MS), {"complete_bars": 1})
        sql, = query.call_args.args
        self.assertIn("FROM kline_1h", sql)
        self.assertIn("HAVING count(*) = 4", sql)
        self.assertIn("AND count(DISTINCT time) = 4", sql)


class RandomEntryTests(unittest.TestCase):
    def test_seeded_small_sample(self):
        hour = DAY_MS // 24
        trades = [Trade("example", DAY_MS, DAY_MS + hour, 1, 100, 0, 0, 10, False)]
        prices = {("example", day * DAY_MS + offset * hour): (price, price)
                  for day, exit_price in enumerate((90, 110, 120))
                  for offset, price in enumerate((100, exit_price))}
        options = dict(start=0, end=3 * DAY_MS, step=hour, cohort_ms=DAY_MS, slip_bps=0, draws=20, seed=42)
        result = random_entry_test(trades, prices, {}, **options)
        self.assertEqual(result, random_entry_test(trades, prices, {}, **options))
        self.assertEqual(result["eligible_shifts_min"], 3)
        self.assertAlmostEqual(result["statistics"]["net"]["observed_on_price_grid"], 10)
        for stats in result["statistics"].values():
            for key in ("p_one_sided", "p_using_actual_fills_diagnostic"):
                self.assertGreaterEqual(stats[key], 1 / (options["draws"] + 1))
                self.assertLessEqual(stats[key], 1)
