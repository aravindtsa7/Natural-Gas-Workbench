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
import multi_session_research as multi
import research_backtest as daily
import test_research_backtest as fixtures


FIELDS = {key: fixtures.CONTRACT[key] for key in dhan_chart.CONTRACT_FIELDS}
REQUEST = {**FIELDS, "start": "2026-12-10", "end": "2026-12-11", "lookback": 2, "cutoff": "09:05",
           "round_trip_fee": "0.30", "slippage_per_fill": "0.20"}


def seed(store, day, *, prices=fixtures.FIXTURE, missing=(), contract=fixtures.CONTRACT, source="Dhan"):
    rows = [(day + row[0][10:], *row[1:]) for i, row in enumerate(fixtures.fixture_rows(prices)) if i not in missing]
    with closing(store.db()) as db, db:
        key = db.execute("insert into dhan_minute_sessions "
                         "(source,symbol,instrument,security_id,expiry,strike,side,session,candle_count) "
                         "values (?,?,?,?,?,?,?,?,?)", (source, *(contract[k] for k in
                         ("symbol", "instrument", "security_id", "expiry", "strike", "side")), day, len(rows))).lastrowid
        db.executemany("insert into dhan_minute_bars "
                       "(session_id,timestamp,open,high,low,close,volume_raw) values (?,?,?,?,?,?,?)",
                       ((key, *row) for row in rows))
    return key


class MultiSessionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = Store(Path(temp.name) / "test.sqlite")
        self.enterContext(patch.object(dhan_chart, "today_ist", return_value=dt.date(2026, 12, 16)))
        self.network = self.enterContext(patch("mcx_option_session.read_dhan", side_effect=AssertionError("Research is offline")))
        self.addCleanup(self.network.assert_not_called)

    def test_independent_indicators_and_no_fill_at_cutoff_or_next_session(self):
        late_breakout = [(10, 11, 9, 10)] * 4 + [(10, 20, 9, 19), (18, 20, 15, 19)]
        seed(self.store, "2026-12-10", prices=late_breakout)
        seed(self.store, "2026-12-11", prices=[(100, 101, 99, 100)] * 6)
        result = multi.run(self.store, REQUEST)["result"]
        self.assertEqual([d["status"] for d in result["days"]], ["no_trade", "no_trade"])
        self.assertEqual(result["summary"]["zero_trade_sessions"], 2)
        self.assertEqual(result["summary"]["trade_count"], 0)
        self.assertTrue(all(not d["trades"] for d in result["days"]))

    def test_missing_exact_day_cutoff_and_gap_skip_without_zero_pnl(self):
        seed(self.store, "2026-12-10")
        seed(self.store, "2026-12-11", contract={**fixtures.CONTRACT, "security_id": "700002", "strike": "395"})
        seed(self.store, "2026-12-12", missing=(5,))
        seed(self.store, "2026-12-13", missing=(3,))
        seed(self.store, "2026-12-14", prices=[(10, 11, 9, 10)] * 6)
        seed(self.store, "2026-12-15", source="SYNTHETIC")
        result = multi.run(self.store, {**REQUEST, "end": "2026-12-15"})["result"]
        days = result["days"]
        self.assertEqual([d["status"] for d in days], ["traded", "skipped", "skipped", "skipped", "no_trade", "skipped"])
        self.assertIn("No saved snapshot", days[1]["reason"])
        self.assertIn("cutoff candle is unavailable", days[2]["reason"])
        self.assertIn("next-minute execution bar", days[3]["reason"])
        self.assertIsNone(days[1]["input_hash"])
        self.assertRegex(days[2]["input_hash"], r"^[a-f0-9]{64}$")
        self.assertTrue(all(d["net_per_unit"] is None and d["trade_count"] is None for d in days if d["status"] == "skipped"))
        self.assertEqual((days[4]["net_per_unit"], days[4]["cumulative_net_per_unit"]), ("0", "1.3"))
        self.assertEqual(result["summary"], {"requested_sessions": 6, "usable_sessions": 2, "skipped_sessions": 4,
                         "zero_trade_sessions": 1, "trade_count": 1, "gross_per_unit": "2", "fees_per_unit": "0.3",
                         "slippage_per_unit": "0.4", "net_per_unit": "1.3", "cumulative_net_per_unit": "1.3",
                         "max_drawdown_per_unit": "0"})
        all_skipped = multi.run(self.store, {**REQUEST, "start": "2026-12-11"})["result"]
        self.assertIsNone(all_skipped["summary"]["net_per_unit"])
        self.assertIsNone(all_skipped["summary"]["max_drawdown_per_unit"])

    def test_drawdown_uses_closed_trade_equity_starting_at_zero(self):
        for day, exit_open in (("2026-12-10", 12), ("2026-12-11", 17), ("2026-12-12", 11)):
            seed(self.store, day, prices=fixtures.FIXTURE[:-1] + [(exit_open, 18, 10, 16)])
        report = multi.run(self.store, {**REQUEST, "end": "2026-12-12"})
        days = report["result"]["days"]
        self.assertEqual([Decimal(d["cumulative_net_per_unit"]) for d in days], list(map(Decimal, ("-1.7", "1.6", "-1.1"))))
        self.assertEqual([Decimal(d["drawdown_per_unit"]) for d in days], list(map(Decimal, ("1.7", "0", "2.7"))))
        self.assertEqual(report["result"]["summary"]["max_drawdown_per_unit"], "2.7")
        for day in days:
            trade, = day["trades"]
            self.assertEqual(trade["entry_time"], day["session"] + "T09:03:00+05:30")
            self.assertEqual(trade["exit_time"], day["session"] + "T09:05:00+05:30")

    def test_http_contract_date_reproducibility_and_reopen_without_snapshot_rows(self):
        seed(self.store, "2026-12-10")
        last = seed(self.store, "2026-12-11")
        saved_single = daily.run(self.store, {**fixtures.REQUEST, "session_id": last})
        http = server(self.store.path, 0)
        thread = threading.Thread(target=http.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(http.server_close)
        self.addCleanup(http.shutdown)
        base = f"http://127.0.0.1:{http.server_port}"

        def call(route, body, code=200):
            request = Request(base + "/api/research-multi-" + route, data=json.dumps(body).encode(),
                              headers={"Content-Type": "application/json", "Origin": base})
            try:
                response = urlopen(request, timeout=5)
            except HTTPError as error:
                response = error
            with response:
                self.assertEqual(response.code, code)
                return json.load(response)

        self.assertEqual(call("state", {})["contracts"], [fixtures.CONTRACT])
        call("run", {**REQUEST, "end": "2026-12-16"}, 400)
        call("run", {**REQUEST, "strike": "395"}, 404)
        first, second = call("run", REQUEST), call("run", REQUEST)
        self.assertNotEqual(first["id"], second["id"])
        self.assertEqual(first["fingerprint"], second["fingerprint"])
        self.assertEqual(first["result"], second["result"])
        combined_day = first["result"]["days"][-1]
        self.assertEqual(combined_day["input_hash"], saved_single["input_hash"])
        self.assertEqual(combined_day["trades"], saved_single["result"]["trades"])
        with closing(self.store.db()) as db, db:
            db.execute("delete from dhan_minute_bars")
            db.execute("delete from dhan_minute_sessions")
        self.assertEqual(call("report", {"id": first["id"]}), first)
        self.assertEqual(daily.view(self.store, saved_single["id"]), saved_single)
        with closing(self.store.db()) as db, db:
            db.execute("update research_multi_session_runs set saved_inputs='{}' where id=?", (second["id"],))
        self.assertIn("hash check", call("report", {"id": second["id"]}, 409)["error"])

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_browser_like_multi_session_ui_against_workbench_http(self):
        seed(self.store, "2026-12-10")
        seed(self.store, "2026-12-12", prices=[(10, 11, 9, 10)] * 6)
        http = server(self.store.path, 0)
        threading.Thread(target=http.serve_forever, daemon=True).start()
        self.addCleanup(http.server_close)
        self.addCleanup(http.shutdown)
        base = f"http://127.0.0.1:{http.server_port}"
        result = subprocess.run(["node", str(Path(__file__).with_name("test_ui_smoke.cjs")), base, "--multi"],
                                capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Multi-session UI smoke passed", result.stdout)
        self.assertEqual(len(multi.state(self.store)["reports"]), 1)
