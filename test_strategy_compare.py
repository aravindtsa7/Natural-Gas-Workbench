import datetime as dt
import json
import shutil
import subprocess
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from app import Store, server
import dhan_chart
import multi_session_research as multi
import research_backtest as daily
import strategy_compare as compare
from test_multi_session_research import seed
from test_research_backtest import CONTRACT


DAY = "2026-12-10"
FIELDS = {key: CONTRACT[key] for key in dhan_chart.CONTRACT_FIELDS}
EXECUTION = {"cutoff": "09:06", "round_trip_fee": "0.30", "slippage_per_fill": "0.20"}
STRATEGIES = [{"id": compare.BASELINE, "parameters": {"lookback": 2}},
              {"id": compare.OPENING, "parameters": {"window": 2, "session_start": "09:00"}},
              {"id": compare.REBOUND, "parameters": {"lookback": 2}}]
REQUEST = {**FIELDS, **EXECUTION, "start": DAY, "end": DAY, "strategies": STRATEGIES}
PRICES = [(10, 12, 9, 10), (10, 13, 9, 11), (11, 15, 10, 14), (14, 15, 8, "10.5"),
          (11, 12, 10, 11), (12, 13, 10, 12), (17, 18, 16, 17)]
FLAT = [(10, 11, 9, 10)] * 7


class StrategyCompareTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = Store(Path(temp.name) / "test.sqlite")
        self.enterContext(patch.object(dhan_chart, "today_ist", return_value=dt.date(2026, 12, 16)))
        upstream = self.enterContext(patch("mcx_option_session.read_dhan", side_effect=AssertionError("Comparison is offline")))
        self.addCleanup(upstream.assert_not_called)

    def start_http(self):
        http = server(self.store.path, 0)
        threading.Thread(target=http.serve_forever, daemon=True).start()
        self.addCleanup(http.server_close)
        self.addCleanup(http.shutdown)
        return f"http://127.0.0.1:{http.server_port}"

    def test_three_hand_calculated_trades_share_entry_exit_and_costs(self):
        key = seed(self.store, DAY, prices=PRICES)
        report = compare.run(self.store, REQUEST)
        self.assertEqual(report["result"]["common_dates"], [DAY])
        by_strategy = report["result"]["strategies"]
        cases = ((compare.BASELINE, "breakout_level", "13", "09:02", "09:03", "14", "14.2", "3", "2.3"),
                 (compare.OPENING, "opening_range_high", "13", "09:02", "09:03", "14", "14.2", "3", "2.3"),
                 (compare.REBOUND, "previous_range_low", "9", "09:03", "09:04", "11", "11.2", "6", "5.3"))
        for version, level_field, level, signal, entry, opening, modeled_buy, gross, net in cases:
            with self.subTest(version=version):
                day, = by_strategy[version]["days"]
                trade, = day["trades"]
                self.assertEqual(trade[level_field], level)
                self.assertEqual(trade["signal_candle"], f"{DAY}T{signal}:00+05:30")
                self.assertEqual(trade["signal_completed"], f"{DAY}T{entry}:00+05:30")
                self.assertEqual(trade["entry_time"], trade["signal_completed"])
                self.assertEqual(trade["exit_time"], f"{DAY}T09:06:00+05:30")
                self.assertEqual((trade["entry_bar_open"], trade["modeled_entry"], trade["exit_bar_open"], trade["modeled_exit"]),
                                 (opening, modeled_buy, "17", "16.8"))
                self.assertEqual([day[f] for f in ("trade_count", "gross_per_unit", "fees_per_unit", "slippage_per_unit", "net_per_unit")],
                                 [1, gross, "0.3", "0.4", net])
        single = daily.run(self.store, {**EXECUTION, "session_id": key, "lookback": 2})
        self.assertEqual(report["result"]["snapshot_hashes"][DAY], single["input_hash"])
        self.assertEqual(by_strategy[compare.BASELINE]["days"][0]["trades"], single["result"]["trades"])

    def test_opening_range_uses_exact_start_freezes_high_and_has_no_lookahead(self):
        prices = [(10, 70, 9, 10), (10, 11, 9, 10), (10, 12, 9, 11), (11, 50, 9, 12),
                  (12, 15, 10, 13), (14, 16, 13, 15), (17, 19, 16, 18)]
        seed(self.store, DAY, prices=prices)
        seed(self.store, "2026-12-11", prices=prices[:5] + [(14, 90, 8, 85), (17, 99, 8, 95)])
        choices = [STRATEGIES[0], {"id": compare.OPENING, "parameters": {"window": 2, "session_start": "09:01"}}]
        result = compare.run(self.store, {**REQUEST, "end": "2026-12-11", "strategies": choices})["result"]
        opening = result["strategies"][compare.OPENING]["days"]
        baseline = result["strategies"][compare.BASELINE]["days"]
        self.assertEqual([day["status"] for day in baseline], ["no_trade", "no_trade"])
        for day in opening:
            trade, = day["trades"]
            self.assertEqual(trade["opening_range_high"], "12")
            self.assertEqual(trade["signal_candle"][11:], "09:04:00+05:30")
            self.assertEqual(trade["net_per_unit"], "2.3")
        self.assertEqual(opening[0]["gross_per_unit"], opening[1]["gross_per_unit"])

    def test_rolling_rebound_requires_strict_cross_and_ignores_following_highs_and_closes(self):
        prices = FLAT[:2] + [(10, 11, 9, 10), (10, 11, 8, 9), (10, 11, 7, 10), (13, 14, 10, 12), (15, 16, 14, 15)]
        seed(self.store, DAY, prices=prices)
        seed(self.store, "2026-12-11", prices=prices[:5] + [(13, 80, 3, 78), (15, 90, 3, 82)])
        result = compare.run(self.store, {**REQUEST, "end": "2026-12-11", "strategies": [STRATEGIES[2]]})["result"]
        for day in result["strategies"][compare.REBOUND]["days"]:
            trade, = day["trades"]
            self.assertEqual(trade["signal_candle"][11:], "09:04:00+05:30")
            self.assertEqual(trade["previous_range_low"], "8")
            self.assertEqual(trade["net_per_unit"], "1.3")

    def test_signals_with_entry_at_cutoff_do_not_trade_or_carry(self):
        seed(self.store, DAY, prices=FLAT[:5] + [(10, 14, 8, 13), (13, 14, 12, 13)])
        seed(self.store, "2026-12-11", prices=[(100, 101, 99, 100)] * 7)
        result = compare.run(self.store, {**REQUEST, "end": "2026-12-11"})["result"]
        self.assertEqual(result["common_dates"], [DAY, "2026-12-11"])
        for series in result["strategies"].values():
            self.assertEqual([d["status"] for d in series["days"]], ["no_trade", "no_trade"])
            self.assertEqual(series["summary"]["trade_count"], 0)
            self.assertEqual(series["summary"]["net_per_unit"], "0")

    def test_common_eligibility_excludes_all_for_one_strategy_or_bad_snapshot_and_distinguishes_zero_trades(self):
        seed(self.store, DAY, prices=PRICES)
        seed(self.store, "2026-12-11", prices=FLAT)
        seed(self.store, "2026-12-12", prices=PRICES, missing=(0,))
        seed(self.store, "2026-12-13", prices=PRICES, missing=(3,))
        seed(self.store, "2026-12-14", prices=PRICES, missing=(6,))
        seed(self.store, "2026-12-15", prices=PRICES, contract={**CONTRACT, "security_id": "700002", "strike": "395"})
        result = compare.run(self.store, {**REQUEST, "end": "2026-12-15"})["result"]
        self.assertEqual(result["common_dates"], [DAY, "2026-12-11"])
        excludes = result["excluded_dates"]
        self.assertEqual([d["session"] for d in excludes], [f"2026-12-{day}" for day in range(12, 16)])
        self.assertEqual(excludes[0]["reasons"], [{"strategy_id": compare.OPENING,
                                                   "reason": "The configured opening-range start candle is unavailable."}])
        self.assertIn("contiguous next-minute execution bar", excludes[1]["reasons"][0]["reason"])
        self.assertIn("cutoff candle is unavailable", excludes[2]["reasons"][0]["reason"])
        self.assertIn("No saved snapshot", excludes[3]["reasons"][0]["reason"])
        self.assertIsNone(result["snapshot_hashes"]["2026-12-15"])
        for series in result["strategies"].values():
            self.assertEqual([d["status"] for d in series["days"]], ["traded", "no_trade"] + ["skipped"] * 4)
            self.assertEqual(series["days"][1]["net_per_unit"], "0")
            self.assertEqual(series["days"][1]["cumulative_net_per_unit"], series["days"][0]["net_per_unit"])
            self.assertTrue(all(d["net_per_unit"] is None and d["trade_count"] is None for d in series["days"][2:]))
        baseline = compare.run(self.store, {**REQUEST, "start": "2026-12-12", "end": "2026-12-12", "strategies": [STRATEGIES[0]]})
        self.assertEqual(baseline["result"]["common_dates"], ["2026-12-12"])

    def test_too_short_window_and_drawdown_on_closed_trade_net(self):
        seed(self.store, DAY, prices=PRICES[:-1] + [(12, 13, 10, 12)])
        seed(self.store, "2026-12-11", prices=PRICES)
        request = {**REQUEST, "end": "2026-12-11"}
        result = compare.run(self.store, request)["result"]["strategies"]
        self.assertEqual(result[compare.BASELINE]["summary"]["max_drawdown_per_unit"], "2.7")
        self.assertEqual(result[compare.BASELINE]["summary"]["cumulative_net_per_unit"], "-0.4")
        choices = [STRATEGIES[0], {"id": compare.OPENING, "parameters": {"window": 5, "session_start": "09:00"}}]
        too_short = compare.run(self.store, {**request, "strategies": choices})["result"]
        self.assertEqual(too_short["common_dates"], [])
        self.assertIn("too few candles", too_short["excluded_dates"][0]["reasons"][0]["reason"])
        self.assertIsNone(too_short["strategies"][compare.BASELINE]["summary"]["max_drawdown_per_unit"])

    def test_http_isolation_exact_input_reproducible_and_reopen_after_snapshot_removal(self):
        key = seed(self.store, DAY, prices=PRICES)
        saved_single = daily.run(self.store, {**EXECUTION, "session_id": key, "lookback": 2})
        saved_multi = multi.run(self.store, {**FIELDS, **EXECUTION, "start": DAY, "end": DAY, "lookback": 2})
        base = self.start_http()

        def call(route, body, status=200):
            request = Request(base + "/api/research-compare-" + route, data=json.dumps(body).encode(),
                              headers={"Content-Type": "application/json", "Origin": base})
            try:
                response = urlopen(request, timeout=5)
            except HTTPError as exc:
                response = exc
            with response:
                self.assertEqual(response.status, status)
                self.assertEqual(response.headers["Cache-Control"], "no-store")
                return json.load(response)

        self.assertEqual(call("state", {})["contracts"], [CONTRACT])
        call("run", {**REQUEST, "end": "2026-12-16"}, 400)
        call("run", {**REQUEST, "strike": "999"}, 404)
        call("run", {**REQUEST, "strategies": [STRATEGIES[0], STRATEGIES[0]]}, 400)
        call("run", {**REQUEST, "strategies": [{"id": compare.OPENING, "parameters": {"window": 2}}]}, 400)
        call("run", {**REQUEST, "strategies": [{"id": "unknown", "parameters": {}}]}, 400)
        call("run", {**REQUEST, "round_trip_fee": "-1"}, 400)
        first, second, third = [call("run", REQUEST) for _ in range(3)]
        self.assertNotEqual(first["id"], second["id"])
        self.assertEqual(first["fingerprint"], second["fingerprint"])
        self.assertEqual(first["result"], second["result"])
        self.assertEqual(first["result"]["snapshot_hashes"][DAY], saved_single["input_hash"])
        self.assertEqual(first["input"]["strategies"][0]["name"], daily.STRATEGY)
        self.assertEqual(first["input"]["fill_model"], compare.FILL_MODEL)
        with closing(self.store.db()) as db, db:
            db.execute("delete from dhan_minute_bars")
            db.execute("delete from dhan_minute_sessions")
            db.execute("update research_strategy_comparisons set saved_inputs='{}' where id=?", (second["id"],))
            db.execute("update research_strategy_comparisons set result='{}' where id=?", (third["id"],))
        self.assertEqual(call("state", {})["contracts"], [])
        self.assertEqual(call("report", {"id": first["id"]}), first)
        self.assertIn("hash check", call("report", {"id": second["id"]}, 409)["error"])
        self.assertIn("ledger differs", call("report", {"id": third["id"]}, 409)["error"])
        self.assertEqual(daily.view(self.store, saved_single["id"]), saved_single)
        self.assertEqual(multi.view(self.store, saved_multi["id"]), saved_multi)

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_browser_like_comparison_ui_with_common_dates_and_offline_reopen(self):
        seed(self.store, DAY, prices=PRICES)
        seed(self.store, "2026-12-11", prices=FLAT)
        seed(self.store, "2026-12-12", prices=PRICES, missing=(0,))
        result = subprocess.run(["node", str(Path(__file__).with_name("test_ui_smoke.cjs")), self.start_http(), "--compare"],
                                capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Strategy comparison UI smoke passed", result.stdout)
