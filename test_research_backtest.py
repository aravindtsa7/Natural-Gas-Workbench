import datetime as dt
import json
import shutil
import subprocess
import tempfile
import threading
import unittest
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from app import Store, server
import dhan_chart
import research_backtest as research


DAY = "2026-12-11"
START = dt.datetime.fromisoformat(DAY + "T09:00:00+05:30")
FIXTURE = [
    (10, 11, 9, 10), (10, 12, 9, 11), (11, "12.8", 10, "12.5"),
    (13, 14, 12, "12.5"), (14, 16, 13, 15), (15, 18, 14, 17),
]
REQUEST = {"session_id": 1, "lookback": 2, "round_trip_fee": "0.30", "slippage_per_fill": ".20", "cutoff": "09:05"}
CONTRACT = {"symbol": "NATGASMINI", "instrument": "OPTFUT", "security_id": "700001",
            "expiry": "2026-12-23", "strike": "390", "side": "PE"}


def fixture_rows(prices=FIXTURE):
    return [((START + i * research.MINUTE).isoformat(), *map(str, bar), "0.123456789012345678901")
            for i, bar in enumerate(prices)]


def synthetic_snapshot(store, rows=None, *, source="Dhan", symbol="NATGASMINI", instrument="OPTFUT",
                       key="700001", strike="390"):
    if rows is None:
        rows = fixture_rows()
    with closing(store.db()) as db, db:
        snapshot = db.execute("insert into dhan_minute_sessions "
                              "(source,symbol,instrument,security_id,expiry,strike,side,session,candle_count) "
                              "values (?,?,?,?,?,?,?,?,?)", (source, symbol, instrument, key,
                              CONTRACT["expiry"], strike, CONTRACT["side"], DAY, len(rows))).lastrowid
        db.executemany("insert into dhan_minute_bars "
                       "(session_id,timestamp,open,high,low,close,volume_raw) values (?,?,?,?,?,?,?)",
                       ((snapshot, *row) for row in rows))
    return snapshot


class ResearchCalculationTests(unittest.TestCase):
    def simulate(self, rows=None, **changes):
        if rows is None:
            rows = fixture_rows()
        metadata = {"contract": CONTRACT, "session": DAY, "candle_count": len(rows), "source": "Dhan", "interval_minutes": 1}
        settings = research.run_settings({**REQUEST, **changes}, DAY)
        return research.calculate(metadata, rows, settings)

    def test_signal_uses_completed_close_and_next_open_with_decimal_costs(self):
        result = self.simulate()
        trade, = result["trades"]
        self.assertEqual(trade["signal_candle"], DAY + "T09:02:00+05:30")
        self.assertEqual(trade["signal_completed"], DAY + "T09:03:00+05:30")
        self.assertEqual(trade["entry_time"], trade["signal_completed"])
        self.assertEqual(trade["exit_time"], DAY + "T09:05:00+05:30")
        self.assertEqual(trade["breakout_level"], "12")
        self.assertEqual(trade["signal_close"], "12.5")
        self.assertEqual([trade[k] for k in ("entry_bar_open", "exit_bar_open", "modeled_entry", "modeled_exit",
                         "gross_per_unit", "round_trip_fee", "total_slippage", "net_per_unit")],
                         ["13", "15", "13.2", "14.8", "2", "0.3", "0.4", "1.3"])
        changed = fixture_rows(FIXTURE[:3] + [(13, 70, 12, 68), (14, 80, 13, 75), (15, 90, 14, 85), (70, 90, 60, 80)])
        self.assertEqual(self.simulate(changed)["trades"], result["trades"])
        self.assertEqual(self.simulate([(*row[:-1], "0") for row in changed])["trades"], result["trades"])
        no_costs = self.simulate(round_trip_fee="0", slippage_per_fill="0")
        self.assertEqual(Decimal(no_costs["net_per_unit"]), Decimal(2))

    def test_high_only_breakout_and_signal_at_cutoff_are_ineligible(self):
        # The 09:02 high breaks out, but the close ties the preceding high.
        # The 09:04 completed close breaks out, but its next open is the cutoff.
        bars = FIXTURE[:2] + [(11, 13, 10, 12), (13, 14, 12, 13), (14, 20, 13, 19), FIXTURE[-1]]
        self.assertEqual(self.simulate(fixture_rows(bars))["trades"], [])

    def test_rejects_missing_next_open_duplicate_and_missing_or_early_cutoff(self):
        rows = fixture_rows()
        with self.assertRaisesRegex(research.BacktestError, "next-minute execution bar"):
            self.simulate(rows[:3] + rows[4:])
        with self.assertRaisesRegex(research.BacktestError, "Duplicate candle"):
            self.simulate(rows[:3] + [rows[2]] + rows[3:])
        with self.assertRaisesRegex(research.BacktestError, "cutoff candle is unavailable"):
            self.simulate(cutoff="09:06")
        with self.assertRaisesRegex(research.BacktestError, "too few candles"):
            self.simulate(cutoff="09:03")
        with self.assertRaisesRegex(research.BacktestError, "outside the selected IST minute date"):
            self.simulate(rows[:-1] + [("2026-12-12T00:00:00+05:30", *rows[-1][1:])])

    def test_rejects_invalid_costs_and_a_negative_modeled_exit(self):
        for change in ({"round_trip_fee": ""}, {"round_trip_fee": "-1"}, {"round_trip_fee": 1},
                       {"slippage_per_fill": "NaN"}, {"slippage_per_fill": "0.0000001"}):
            with self.subTest(change=change), self.assertRaisesRegex(research.BacktestError, "non-negative"):
                self.simulate(**change)
        with self.assertRaisesRegex(research.BacktestError, "exit below zero"):
            self.simulate(slippage_per_fill="16")


class ResearchHTTPTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = Store(Path(temp.name) / "test.sqlite")
        self.today = self.enterContext(patch.object(dhan_chart, "today_ist", return_value=dt.date(2026, 12, 14)))
        self.network = self.enterContext(patch("mcx_option_session.read_dhan", side_effect=AssertionError("Research is offline")))
        self.serve()
        self.addCleanup(self.network.assert_not_called)

    def serve(self):
        app = server(self.store.path, 0)
        threading.Thread(target=app.serve_forever, daemon=True).start()
        self.addCleanup(app.server_close)
        self.addCleanup(app.shutdown)
        self.base = f"http://127.0.0.1:{app.server_port}"

    def call(self, route, data=None, *, status=200, origin=True):
        headers = {"Content-Type": "application/json"}
        if origin:
            headers["Origin"] = self.base
        # The Origin gate responds before reading the body. Send headers only for this rejection check.
        body = json.dumps(data or {}).encode() if origin else b""
        request = Request(self.base + "/api/" + route, data=body, headers=headers)
        try:
            response = urlopen(request, timeout=5)
        except HTTPError as error:
            response = error
        with response:
            self.assertEqual(response.code, status)
            if route.startswith("research-"):
                self.assertEqual(response.headers["Cache-Control"], "no-store")
            return json.load(response)

    def test_repeated_runs_hash_input_and_reopen_after_source_removal(self):
        synthetic_snapshot(self.store)
        offered, = self.call("research-state")["sessions"]
        self.assertEqual((offered["stored_count"], offered["contract"], offered["last"]),
                         (6, CONTRACT, DAY + "T09:05:00+05:30"))
        first = self.call("research-run", REQUEST)
        second = self.call("research-run", REQUEST)
        third = self.call("research-run", {**REQUEST, "round_trip_fee": "0.4"})
        self.assertNotEqual(first["id"], second["id"])
        self.assertEqual(first["result"], second["result"])
        self.assertEqual(first["input_hash"], second["input_hash"])
        self.assertEqual(first["input_hash"], third["input_hash"])
        self.assertNotEqual(first["result"], third["result"])
        self.assertEqual(first["input"]["contract"], CONTRACT)
        with closing(self.store.db()) as db, db:
            db.execute("delete from dhan_minute_bars")
            db.execute("delete from dhan_minute_sessions")
        self.serve()
        self.assertEqual(self.call("research-report", {"id": first["id"]}), first)
        self.assertEqual([r["id"] for r in self.call("research-state")["runs"]], [3, 2, 1])
        self.assertEqual(self.store.state()["runs"], [])
        self.call("replay", {"id": first["id"]}, status=400)

    def test_isolates_sources_and_rejects_today_and_wrong_intervals(self):
        key = synthetic_snapshot(self.store, source="SYNTHETIC")
        future = synthetic_snapshot(self.store, symbol="NATURALGAS", key="700002")
        wrong_instrument = synthetic_snapshot(self.store, instrument="FUTCOM", key="700003")
        two_minutes = synthetic_snapshot(self.store, fixture_rows()[::2], key="700004")
        for value in (key, future, wrong_instrument):
            self.call("research-run", {**REQUEST, "session_id": value}, status=404)
        self.call("research-run", {**REQUEST, "session_id": two_minutes}, status=422)
        self.assertEqual([s["id"] for s in self.call("research-state")["sessions"]], [two_minutes])
        self.today.return_value = dt.date.fromisoformat(DAY)
        self.assertEqual(self.call("research-state")["sessions"], [])
        self.call("research-run", {**REQUEST, "session_id": two_minutes}, status=422)
        self.assertEqual(self.call("research-state")["runs"], [])

    def test_gap_or_logical_duplicate_writes_no_report(self):
        rows = fixture_rows()
        index = synthetic_snapshot(self.store, rows[:3] + rows[4:])
        self.assertIn("next-minute execution bar",
                      self.call("research-run", {**REQUEST, "session_id": index}, status=422)["error"])
        duplicate = (rows[2][0].replace("+05:30", ".000000+05:30"), *rows[2][1:])
        key = synthetic_snapshot(self.store, rows + [duplicate], key="700002", strike="395")
        self.assertIn("Duplicate candle", self.call("research-run", {**REQUEST, "session_id": key}, status=422)["error"])
        self.assertEqual(self.call("research-state")["runs"], [])

    def test_rejects_cross_origin_and_detects_report_hash_and_ledger_tampering(self):
        synthetic_snapshot(self.store)
        self.call("research-run", REQUEST, status=403, origin=False)
        first = self.call("research-run", REQUEST)
        second = self.call("research-run", REQUEST)
        with closing(self.store.db()) as db, db:
            db.execute("update research_backtest_runs set input_bars='[]' where id=?", (first["id"],))
            db.execute("update research_backtest_runs set result='{}' where id=?", (second["id"],))
        self.assertIn("hash check", self.call("research-report", {"id": first["id"]}, status=409)["error"])
        self.assertIn("ledger differs", self.call("research-report", {"id": second["id"]}, status=409)["error"])

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_browser_like_research_against_workbench_http(self):
        synthetic_snapshot(self.store)
        result = subprocess.run(["node", str(Path(__file__).with_name("test_ui_smoke.cjs")), self.base, "--research"],
                                capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Research UI smoke passed", result.stdout)
        self.assertEqual(len(self.call("research-state")["runs"]), 1)


if __name__ == "__main__":
    unittest.main()
