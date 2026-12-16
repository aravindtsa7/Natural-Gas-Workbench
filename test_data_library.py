import datetime as dt
import hashlib
import json
import shutil
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from app import Store, server
import dhan_chart
import research_backtest
from test_multi_session_research import seed
from test_research_backtest import CONTRACT, DAY, REQUEST


FILTERS = {field: CONTRACT[field] for field in dhan_chart.CONTRACT_FIELDS}
SETTINGS = {field: value for field, value in REQUEST.items() if field != "session_id"}


class DataLibraryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "library.sqlite"
        self.store = Store(self.path)
        self.enterContext(patch.object(dhan_chart, "today_ist", return_value=dt.date(2027, 2, 1)))
        upstream = self.enterContext(patch("mcx_option_session.read_dhan", side_effect=AssertionError("Library is offline")))
        self.addCleanup(upstream.assert_not_called)
        self.http = server(self.path, 0)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.addCleanup(self.http.server_close)
        self.addCleanup(self.http.shutdown)
        self.origin = f"http://127.0.0.1:{self.http.server_port}"

    def call(self, action, body, status=200):
        request = Request(self.origin + "/api/" + action, data=json.dumps(body).encode(),
                          headers={"Origin": self.origin, "Content-Type": "application/json"})
        try:
            response = urlopen(request, timeout=5)
        except HTTPError as exc:
            response = exc
        with response:
            self.assertEqual(response.status, status)
            self.assertEqual(response.headers["Cache-Control"], "no-store")
            return json.load(response)

    def test_observed_coverage_filter_exact_identity_and_source(self):
        good = seed(self.store, DAY)
        other = seed(self.store, DAY, contract={**CONTRACT, "strike": "391", "side": "CE", "security_id": "700002"})
        seed(self.store, DAY, source="Demo")
        seed(self.store, DAY, contract={**CONTRACT, "symbol": "NATURALGAS", "security_id": "700003"})
        seed(self.store, DAY, contract={**CONTRACT, "instrument": "FUTCOM", "security_id": "700004"})
        all_sessions = self.call("research-library", {})
        self.assertEqual({row["id"] for row in all_sessions["sessions"]}, {good, other})
        self.assertFalse(all_sessions["expired_archive_available"])
        for change in ({"security_id": "70000"}, {"expiry": "2026-12-24"}, {"side": "CE"}, {"strike": "391"}):
            with self.subTest(change=change):
                self.assertEqual(self.call("research-library", {"filters": {**FILTERS, **change}})["sessions"], [])
        snapshot, = self.call("research-library", {"filters": {**FILTERS, "strike": "390.00"}})["sessions"]
        self.assertEqual((snapshot["source"], snapshot["interval_minutes"], snapshot["session"], snapshot["candle_count"]),
                         ("Dhan", 1, DAY, 6))
        self.assertEqual(snapshot["coverage"], {"first": DAY + "T09:00:00+05:30", "last": DAY + "T09:05:00+05:30",
                         "gaps": [], "absent_between": 0, "full_session_verified": False})
        self.assertEqual(snapshot["eligibility"], {"status": "unchecked"})

    def test_current_execution_rules_and_expired_offline_chart_preserve_db_and_report(self):
        good = seed(self.store, DAY)
        gap = seed(self.store, "2026-12-10", missing=(3,))
        missing_cutoff = seed(self.store, "2026-12-09", missing=(5,))
        report = research_backtest.run(self.store, {**REQUEST, "session_id": good})
        before = hashlib.sha256(self.path.read_bytes()).hexdigest()
        result = self.call("research-library", {"filters": FILTERS, "settings": SETTINGS})
        self.assertEqual(result["settings"]["strategy"], research_backtest.STRATEGY)
        snapshots = {row["id"]: row for row in result["sessions"]}
        self.assertEqual(snapshots[good]["eligibility"], {"status": "eligible"})
        self.assertEqual(snapshots[gap]["coverage"]["absent_between"], 1)
        self.assertFalse(snapshots[gap]["coverage"]["full_session_verified"])
        self.assertIn("contiguous next-minute execution bar", snapshots[gap]["eligibility"]["reason"])
        self.assertIn("cutoff candle is unavailable", snapshots[missing_cutoff]["eligibility"]["reason"])
        changed = self.call("research-library", {"filters": FILTERS, "settings": {**SETTINGS, "cutoff": "09:03"}})
        self.assertIn("cutoff leaves too few candles", changed["sessions"][0]["eligibility"]["reason"])
        unavailable = self.call("research-library", {"filters": FILTERS, "settings": {**SETTINGS, "cutoff": "09:06"}})
        self.assertEqual(unavailable["sessions"][0]["eligibility"]["status"], "ineligible")
        self.assertIn("cutoff candle is unavailable", unavailable["sessions"][0]["eligibility"]["reason"])
        chart = self.call("dhan-chart", {"id": good})
        self.assertTrue(chart["cached"])
        self.assertEqual(chart["bars"][0][-1], "0.123456789012345678901")
        self.assertEqual(chart["summary"]["volume_raw"], "0.740740734074074073406")
        self.assertIsNone(chart["summary"]["volume_lots"])
        self.call("dhan-chart", {"id": 999}, status=404)
        self.assertIn("expired", self.call("dhan-load", {**FILTERS, "session": DAY}, status=400)["error"])
        self.assertEqual(self.call("research-report", {"id": report["id"]}), report)
        self.assertEqual(hashlib.sha256(self.path.read_bytes()).hexdigest(), before)

    def test_validates_filter_and_settings_shape(self):
        for request in ({"filters": {"strike": "NaN"}}, {"filters": {"expiry": "2026-02-30"}},
                        {"filters": {"security_id": 700001}}, {"filters": {"side": "P"}},
                        {"filters": {"symbol": "NATGASMINI"}}, {"settings": {"cutoff": "09:05"}},
                        {"settings": {**SETTINGS, "round_trip_fee": ""}}, {"token": "unused"}):
            with self.subTest(request=request):
                self.assertIn("error", self.call("research-library", request, status=400))

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_library_ui_filters_checks_and_reopens_exact_expired_chart(self):
        good = seed(self.store, DAY)
        gap = seed(self.store, "2026-12-10", missing=(3,))
        seed(self.store, DAY, contract={**CONTRACT, "strike": "391", "security_id": "700002"})
        config = {"filters": FILTERS, "settings": SETTINGS, "sessions": [
            {"id": good, "date": DAY, "count": 6, "first": "09:00", "last": "09:05", "gaps": 0, "eligible": True},
            {"id": gap, "date": "2026-12-10", "count": 5, "first": "09:00", "last": "09:05", "gaps": 1, "eligible": False},
        ]}
        result = subprocess.run(["node", str(Path(__file__).with_name("test_ui_smoke.cjs")), self.origin,
                                 "--library", json.dumps(config)], capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Data Library UI smoke passed", result.stdout)


if __name__ == "__main__":
    unittest.main()
