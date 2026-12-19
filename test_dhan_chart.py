import datetime as dt
import io
import json
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from app import Store, server
import dhan_auth
import dhan_chart
import mcx_option_session as dhan
import research_backtest as research
import test_research_backtest as research_fixtures


ID = "601234"
TOKEN = "mock-dhan-test-token"
CLIENT = "chart-fixture-client"
DATE = "2026-12-14"
CONTRACT = {"security_id": ID, "expiry": "2027-01-21", "strike": "380", "side": "PE"}
MASTER_HEADER = "EXCH_ID,SEGMENT,SECURITY_ID,INSTRUMENT,UNDERLYING_SYMBOL,SYMBOL_NAME,SM_EXPIRY_DATE,STRIKE_PRICE,OPTION_TYPE\n"
MASTER_ROW = f"MCX,M,{ID},OPTFUT,NATGASMINI,NATGASMINI,2027-01-21,380.00000,PE\n"
MASTER = (MASTER_HEADER + MASTER_ROW + "MCX,M,999,OPTFUT,NATGASMINI,NATGASMINI,2026-12-10,380,PE\n"
          "MCX,M,998,OPTFUT,NATURALGAS,NATURALGAS,2027-01-21,380,PE\n").encode()


def wire(session=DATE):
    start = int(dt.datetime.fromisoformat(session + "T22:58:00+05:30").timestamp())
    return (f'{{"timestamp":[{start + 120}.000,"{start}"],"open":[2.10,1.95],"high":[2.20,2.10],'
            '"low":[2.05,1.90],"close":[2.15,2.00],'
            '"volume":[6.2500000000000000000000000001,3.7500]}').encode()


class DhanHTTPTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "app.sqlite"
        self.auth_directory = self.path.parent / "private"
        self.auth = dhan_auth.DhanAuth(CLIENT, TOKEN, directory=self.auth_directory)
        self.serve()
        self.today = self.enterContext(patch.object(dhan_chart, "today_ist", return_value=dt.date(2026, 12, 15)))
        self.opener = self.enterContext(patch.object(dhan, "build_opener"))
        self.upstream = self.opener.return_value.open
        self.upstream.side_effect = self.mock_response
        self.master, self.candles, self.status = MASTER, wire(), 200
        self.response_headers = {}
        self.by_date = None
        self.fetched_dates = []

    def serve(self):
        http = server(self.path, 0, auth=self.auth)
        thread = threading.Thread(target=http.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(http.server_close)
        self.addCleanup(http.shutdown)
        self.base = f"http://127.0.0.1:{http.server_port}"
        self.assertEqual(http.server_address[0], "127.0.0.1")

    def mock_response(self, request, timeout):
        if request.full_url == dhan.MASTER_URL:
            self.assertEqual(request.get_method(), "GET")
            self.assertIsNone(request.get_header("Access-token"))
            response = io.BytesIO(self.master)
            response.status = 200
            return response
        self.assertEqual(request.full_url, dhan.INTRADAY_URL)
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(request.get_header("Access-token"), TOKEN)
        if self.by_date is not None:
            data = json.loads(request.data)
            date = data["fromDate"][:10]
            self.assertEqual(data["securityId"], ID)
            self.assertEqual((data["fromDate"], data["toDate"]), (f"{date} 00:00:00", f"{date} 23:59:59"))
            self.assertEqual((data["instrument"], data["exchangeSegment"], data["interval"]), ("OPTFUT", "MCX_COMM", "1"))
            self.fetched_dates.append(date)
            body, status, headers = self.by_date[date]
            if status >= 300:
                raise HTTPError(request.full_url, status, TOKEN, headers, io.BytesIO(TOKEN.encode()))
            response = io.BytesIO(body)
            response.status, response.headers = status, headers
            return response
        self.assertEqual(json.loads(request.data), {"securityId": ID, "exchangeSegment": "MCX_COMM",
            "instrument": "OPTFUT", "interval": "1", "oi": "false",
            "fromDate": f"{DATE} 00:00:00", "toDate": f"{DATE} 23:59:59"})
        response = io.BytesIO(self.candles)
        response.status = self.status
        response.headers = self.response_headers
        return response

    def call(self, action, payload=None, *, headers=None, status=200):
        data = payload if isinstance(payload, bytes) else json.dumps(payload or {}).encode()
        request = Request(self.base + "/api/dhan-" + action, data=data, headers={
            "Content-Type": "application/json", "Origin": self.base} if headers is None else headers)
        try:
            response = urlopen(request, timeout=10)
        except HTTPError as exc:
            response = exc
        with response:
            self.assertEqual(response.code, status)
            self.assertEqual(response.headers["Cache-Control"], "no-store")
            raw = response.read()
        self.assertNotIn(TOKEN.encode(), raw)
        self.assertNotIn(CLIENT.encode(), raw)
        return json.loads(raw)

    def load(self, status=200, **fields):
        return self.call("load", {**CONTRACT, "session": DATE, **fields}, status=status)

    def batch(self, **fields):
        data = json.dumps({**CONTRACT, **fields}).encode()
        request = Request(self.base + "/api/dhan-range", data=data,
                          headers={"Content-Type": "application/json", "Origin": self.base})
        with urlopen(request, timeout=10) as response:
            self.assertEqual(response.headers.get_content_type(), "application/x-ndjson")
            self.assertEqual(response.headers["Cache-Control"], "no-store")
            events = []
            for raw in response:
                self.assertNotIn(TOKEN.encode(), raw)
                events.append(json.loads(raw))
        self.assertEqual([events[0]["event"], events[-1]["event"]], ["start", "done"])
        results = [event for event in events if event["event"] == "result"]
        self.assertEqual([e["date"] for e in results], events[0]["dates"])
        self.assertEqual([e["date"] for e in events if e["event"] == "checking"], events[0]["dates"])
        return results

    def counts(self):
        with closing(sqlite3.connect(self.path)) as db:
            return tuple(db.execute(f"select count(*) from {table}").fetchone()[0]
                         for table in ("dhan_minute_sessions", "dhan_minute_bars", "candle", "mcx_daily", "runs", "replays"))

    def test_live_response_exact_volume_gaps_and_offline_restart(self):
        self.assertEqual(self.call("contracts")["contracts"], [
            {**CONTRACT, "symbol": "NATGASMINI", "instrument": "OPTFUT"}])
        logs = io.StringIO()
        with redirect_stderr(logs):
            chart = self.load()
        self.assertEqual(logs.getvalue(), "")
        self.assertFalse(chart["cached"])
        self.assertEqual(chart["candle_count"], 2)
        self.assertEqual(chart["coverage"], {
            "first": DATE + "T22:58:00+05:30", "last": DATE + "T23:00:00+05:30", "absent_between": 1,
            "full_session_verified": False,
            "gaps": [{"from": DATE + "T22:59:00+05:30", "to": DATE + "T22:59:00+05:30", "minutes": 1}]})
        self.assertEqual(chart["summary"], {"open": "1.95", "high": "2.20", "low": "1.90", "final_close": "2.15",
            "volume_raw": "10.0000000000000000000000000001", "volume_lots": None})
        self.assertEqual(self.counts(), (1, 2, 0, 0, 0, 0))
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("select volume_raw, volume_lots, typeof(volume_raw) from dhan_minute_bars "
                                        "order by timestamp").fetchall(),
                             [("3.7500", None, "text"), ("6.2500000000000000000000000001", None, "text")])
        self.assertNotIn(TOKEN.encode(), self.path.read_bytes())
        self.assertEqual(self.upstream.call_count, 3)
        self.upstream.side_effect = AssertionError("Saved charts must work offline")
        self.assertEqual(self.call("load", {**CONTRACT, "session": DATE}), {**chart, "cached": True})
        self.serve()
        self.today.return_value = dt.date(2027, 2, 1)
        self.assertEqual(self.call("saved")["sessions"][0]["id"], chart["id"])
        self.assertEqual(self.call("chart", {"id": chart["id"]}), {**chart, "cached": True})
        self.assertEqual(self.upstream.call_count, 3)

    def test_rejects_bad_origin_host_and_json_before_any_provider_request(self):
        for headers, status in (({"Content-Type": "application/json"}, 403),
                                ({"Origin": "https://example.test", "Content-Type": "application/json"}, 403),
                                ({"Origin": self.base, "Host": "example.test", "Content-Type": "application/json"}, 403),
                                ({"Origin": self.base, "Content-Type": "text/plain"}, 415)):
            with self.subTest(headers=headers):
                # These guards reject at the headers. An empty body avoids racing that early close.
                self.call("load", b"", headers=headers, status=status)
        for invalid in (b"[]", b"{", b'{"token":"one","token":"two"}', b"{}" + b" " * 8200):
            with self.subTest(invalid=invalid[:20]):
                self.call("load", invalid, status=400)
        self.upstream.assert_not_called()

    def test_server_authentication_rotates_and_retries_historical_once(self):
        replacement = "chart-fixture-rotated-token"
        self.auth = dhan_auth.DhanAuth(CLIENT, TOKEN, "0123", "JBSWY3DPEHPK3PXP", directory=self.auth_directory)
        self.serve()
        self.assertEqual(self.call("status"), {"state": "configured", "client_id": "********"})
        tokens = []

        def historical(request, timeout):
            if request.full_url == dhan.MASTER_URL:
                return self.mock_response(request, timeout)
            tokens.append(request.get_header("Access-token"))
            if len(tokens) == 1:
                raise HTTPError(request.full_url, 401, TOKEN, {}, io.BytesIO(TOKEN.encode()))
            response = io.BytesIO(wire())
            response.status = 200
            return response

        self.upstream.side_effect = historical
        self.load(status=400, token="browser-must-not-supply-a-token")
        self.upstream.assert_not_called()
        with patch.object(self.auth, "_issue", return_value=(replacement, 253402300000)) as issue:
            self.assertEqual(self.load()["candle_count"], 2)
        issue.assert_called_once()
        self.assertEqual(issue.call_args.args, (TOKEN,))
        self.assertEqual(tokens, [TOKEN, replacement])
        self.assertEqual(self.call("status"), {"state": "connected", "client_id": "********"})
        for secret in (TOKEN, CLIENT, replacement):
            self.assertNotIn(secret.encode(), self.path.read_bytes())

    def test_rejects_wrong_date_product_expiry_and_ambiguous_master(self):
        for fields in ({"session": "2026-12-15"}, {"session": "2026-02-30"},
                       {"expiry": "2026-12-10"}, {"symbol": "NATURALGAS"}, {"token": ""}):
            with self.subTest(fields=fields):
                self.load(status=400, **fields)
        self.upstream.assert_not_called()
        for fields in ({"security_id": "998"}, {"strike": "375"}, {"side": "CE"}):
            self.load(status=400, **fields)
        self.master += MASTER_ROW.replace(ID, "777").encode()
        self.assertEqual(self.call("contracts")["contracts"], [])
        self.load(status=400)
        self.assertTrue(all(c.args[0].full_url == dhan.MASTER_URL for c in self.upstream.call_args_list))
        self.assertEqual(self.counts(), (0, 0, 0, 0, 0, 0))

    def test_rejects_wrong_identity_date_malformed_duplicate_and_partial_data(self):
        start = int(dt.datetime.fromisoformat(DATE + "T22:58:00+05:30").timestamp())
        for body, status, message in (
            (b'{"securityId":"888",' + wire()[1:], 502, "mismatched contract"),
            (wire("2026-12-13"), 502, "outside the requested IST date"),
            (wire().replace(str(start + 120).encode(), str(start).encode()), 502, "Duplicate"),
            (wire().replace(b"[2.10,1.95]", b"[2.10]"), 502, "equally sized"),
            (wire().replace(b"[2.20,2.10]", b"[-2.20,2.10]"), 502, "non-negative"),
            (b'{"partial":true,' + wire()[1:], 502, "partial"),
            (b'{"open":[],"high":[],"low":[],"close":[],"volume":[],"timestamp":[]}', 422, "no bars"),
            (b'{"errorMessage":"mock-dhan-test-token"}', 502, "unexpected response"),
        ):
            with self.subTest(message=message):
                self.candles = body
                self.assertIn(message, self.load(status=status)["error"])
                self.assertEqual(self.counts(), (0, 0, 0, 0, 0, 0))
        self.candles, self.status = wire(), 206
        self.assertIn("full HTTP 200", self.load(status=502)["error"])
        self.status = 200
        self.response_headers = {"Content-Length": str(len(self.candles) + 1)}
        self.assertIn("incomplete", self.load(status=502)["error"])
        self.response_headers = {"Content-Range": "bytes 0-99/200"}
        self.assertIn("partial", self.load(status=502)["error"])
        self.assertEqual(self.call("saved"), {"sessions": []})

    def test_concurrent_duplicate_load_and_conflicting_saved_identity(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.map(lambda _: self.load(), range(2))
        self.assertEqual(first["id"], second["id"])
        self.assertEqual({first["cached"], second["cached"]}, {True, False})
        self.assertEqual(self.upstream.call_count, 2)
        self.assertIn("conflicts", self.load(status=409, strike="390")["error"])
        self.assertEqual(self.counts(), (1, 2, 0, 0, 0, 0))
        self.assertEqual(self.upstream.call_count, 2)

    def seed_dec11_report(self):
        store = Store(self.path)
        rows = research_fixtures.fixture_rows()
        with closing(store.db()) as db, db:
            snapshot = db.execute("insert into dhan_minute_sessions "
                                  "(source,symbol,instrument,security_id,expiry,strike,side,session,candle_count) "
                                  "values (?,?,?,?,?,?,?,?,?)",
                                  ("Dhan", "NATGASMINI", "OPTFUT", ID, CONTRACT["expiry"], CONTRACT["strike"],
                                   CONTRACT["side"], "2026-12-11", len(rows))).lastrowid
            db.executemany("insert into dhan_minute_bars "
                           "(session_id,timestamp,open,high,low,close,volume_raw) values (?,?,?,?,?,?,?)",
                           ((snapshot, *row) for row in rows))
        result = research.run(store, {**research_fixtures.REQUEST, "session_id": snapshot})
        self.assertEqual(result["id"], 1)
        return store, result

    def test_range_mixed_outcomes_retry_and_report_preservation(self):
        store, report = self.seed_dec11_report()
        # Another exact option on the same date must not satisfy this contract's cache lookup.
        research_fixtures.synthetic_snapshot(store, key="700002")
        with closing(store.db()) as db, db:
            db.execute("update dhan_minute_sessions set session='2026-12-10' where security_id='700002'")
            db.execute("update dhan_minute_bars set timestamp=replace(timestamp,'2026-12-11','2026-12-10') "
                       "where session_id=(select id from dhan_minute_sessions where security_id='700002')")
            before = db.execute("select * from research_backtest_runs where id=1").fetchone()
        empty = b'{"open":[],"high":[],"low":[],"close":[],"volume":[],"timestamp":[]}'
        self.by_date = {"2026-12-10": (wire("2026-12-10"), 200, {}), "2026-12-12": (empty, 200, {}),
                        "2026-12-13": (wire("2026-12-12"), 200, {}), "2026-12-14": (b"", 500, {})}
        logs = io.StringIO()
        with redirect_stderr(logs):
            first = self.batch(start="2026-12-10", end="2026-12-14")
        self.assertEqual(logs.getvalue(), "")
        self.assertEqual([r["status"] for r in first], ["saved", "already_saved", "no_bars", "invalid", "request_failed"])
        self.assertEqual(self.fetched_dates, list(self.by_date))
        self.assertEqual(self.upstream.call_count, 5)  # One master plus four uncached dates.
        self.assertEqual(first[1]["id"], report["session_id"])
        self.assertNotIn("holiday", first[2]["detail"].lower())
        self.assertTrue(all("diagnostics" not in result for result in first))
        self.assertEqual(self.counts()[:2], (3, 14))
        self.by_date["2026-12-13"] = wire("2026-12-13"), 200, {}
        self.by_date["2026-12-14"] = wire("2026-12-14"), 200, {}
        retry = self.batch(dates=[r["date"] for r in first if r["status"] not in ("saved", "already_saved")])
        self.assertEqual([r["status"] for r in retry], ["no_bars", "saved", "saved"])
        self.assertEqual(self.fetched_dates[-3:], ["2026-12-12", "2026-12-13", "2026-12-14"])
        self.assertEqual(self.counts()[:2], (5, 18))
        with closing(store.db()) as db:
            self.assertEqual(db.execute("select * from research_backtest_runs where id=1").fetchone(), before)
        self.assertEqual(research.view(store, 1), report)
        self.assertNotIn(TOKEN.encode(), self.path.read_bytes())

        self.upstream.side_effect = AssertionError("Saved charts and coverage must stay offline")
        saved = self.call("coverage")["sessions"]
        self.assertEqual(len(saved), 5)
        newest = saved[0]
        self.assertEqual(newest["session"], "2026-12-14")
        self.assertEqual(newest["coverage"]["absent_between"], 1)
        self.assertFalse(newest["coverage"]["full_session_verified"])
        self.assertEqual(self.call("chart", {"id": newest["id"]})["summary"]["volume_lots"], None)
        self.today.return_value = dt.date(2027, 2, 1)
        self.assertEqual(self.call("chart", {"id": report["session_id"]})["candle_count"], 6)
        self.assertEqual(len(self.call("coverage")["sessions"]), 5)
        self.call("range", {**CONTRACT, "dates": [DATE]}, status=400)

    def test_dec10_next_session_cases_stay_rejected_with_safe_date_diagnostics(self):
        store, report = self.seed_dec11_report()
        dec10, dec11 = "2026-12-10", "2026-12-11"
        next_open = int(dt.datetime.fromisoformat(dec11 + "T09:00:00+05:30").timestamp())
        valid = json.loads(wire(dec10))

        def response(next_count, include_requested):
            arrays = {key: list(values) if include_requested else [] for key, values in valid.items()}
            for i in range(next_count):
                arrays["timestamp"].append(str(next_open + i * 60))
                for field in ("open", "high", "low", "close", "volume"):
                    arrays[field].append(valid[field][0])
            return arrays

        for count, has_requested in ((1, True), (2, True), (1, False)):
            with self.subTest(next_day_bars=count, includes_dec10=has_requested):
                body = response(count, has_requested)
                self.by_date = {dec10: (json.dumps(body).encode(), 200, {"Ignored-Diagnostic-Header": TOKEN})}
                rejected, reused = self.batch(start=dec10, end=dec11, diagnostics=True)
                self.assertEqual(rejected["status"], "invalid")
                self.assertIn(f"outside the requested IST date ({dec11}T09:00:00+05:30)", rejected["detail"])
                self.assertEqual(rejected["diagnostics"], {
                    "fromDate": dec10 + " 00:00:00", "toDate": dec10 + " 23:59:59",
                    "first_ist": dec10 + "T22:58:00+05:30" if has_requested else dec11 + "T09:00:00+05:30",
                    "last_ist": dec11 + ("T09:01:00+05:30" if count == 2 else "T09:00:00+05:30"),
                    "date_counts": {**({dec10: 2} if has_requested else {}), dec11: count},
                })
                self.assertEqual((reused["status"], reused["id"], reused["candle_count"]),
                                 ("already_saved", report["session_id"], 6))
                self.assertNotIn("diagnostics", reused)
                self.assertEqual(self.counts()[:2], (1, 6))

        self.by_date = {dec10: (json.dumps({**response(1, True), "securityId": "99999"}).encode(), 200, {})}
        wrong, _ = self.batch(start=dec10, end=dec11, diagnostics=True)
        self.assertIn("mismatched contract", wrong["detail"])
        self.assertEqual(self.fetched_dates, [dec10] * 4)
        self.assertEqual(research.view(store, 1), report)

    def test_batch_rejects_today_future_too_many_and_duplicate_dates_locally(self):
        for fields in ({"start": "2026-12-11", "end": "2026-12-15"},
                       {"start": "2026-12-01", "end": "2026-12-06"},
                       {"start": "2026-12-13", "end": "2026-12-12"},
                       {"dates": ["2026-12-16"]}, {"dates": [DATE, DATE]},
                       {"dates": [DATE], "diagnostics": "true"}):
            with self.subTest(fields=fields):
                self.call("range", {**CONTRACT, **fields}, status=400)
        self.upstream.assert_not_called()

    def test_batch_stops_on_auth_access_and_rate_errors_without_losing_cached_days(self):
        self.seed_dec11_report()
        plans = [(b"", 401, {}), (b"", 403, {}),
                 (b'{"errorCode":"DH-904","errorMessage":"mock-dhan-test-token"}', 200, {}),
                 (b"", 429, {"Retry-After": "20"})]
        for body, status, headers in plans:
            with self.subTest(status=status):
                self.serve()  # Each provider rejection gets its own request budget and cooldown.
                (self.auth_directory / "dhan-token.json").unlink(missing_ok=True)
                self.by_date = {"2026-12-10": (body, status, headers)}
                before = len(self.fetched_dates)
                results = self.batch(start="2026-12-10", end="2026-12-12")
                self.assertEqual([r["status"] for r in results], ["request_failed", "already_saved", "request_failed"])
                self.assertFalse(results[-1]["attempted"])
                self.assertEqual(self.fetched_dates[before:], ["2026-12-10"])
        before = self.upstream.call_count
        retry = self.batch(dates=["2026-12-10", "2026-12-12"])
        self.assertIn("Dhan requested a rate-limit wait", retry[0]["detail"])
        self.assertEqual(len(self.fetched_dates), len(plans))
        self.assertEqual(self.upstream.call_count, before)

    def test_progress_streams_before_later_provider_response(self):
        release = threading.Event()
        entered = threading.Event()
        self.by_date = {date: (wire(date), 200, {}) for date in ("2026-12-10", "2026-12-11")}

        def pause_last(request, timeout):
            if request.full_url == dhan.INTRADAY_URL and json.loads(request.data)["fromDate"] == "2026-12-11 00:00:00":
                entered.set()
                self.assertTrue(release.wait(5))
            return self.mock_response(request, timeout)

        self.upstream.side_effect = pause_last
        data = json.dumps({**CONTRACT, "start": "2026-12-10", "end": "2026-12-11"}).encode()
        request = Request(self.base + "/api/dhan-range", data=data,
                          headers={"Content-Type": "application/json", "Origin": self.base})
        with urlopen(request, timeout=5) as response:
            try:
                self.assertEqual(json.loads(response.readline())["event"], "start")
                self.assertEqual(json.loads(response.readline())["event"], "checking")
                first = json.loads(response.readline())
                self.assertEqual((first["date"], first["status"]), ("2026-12-10", "saved"))
                self.assertTrue(entered.wait(3))
                self.assertEqual([s["session"] for s in self.call("coverage")["sessions"]], ["2026-12-10"])
            finally:
                release.set()
            self.assertEqual([json.loads(line)["event"] for line in response], ["checking", "result", "done"])

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_range_ui_uses_coverage_and_retries_only_unresolved_dates(self):
        self.seed_dec11_report()
        empty = b'{"open":[],"high":[],"low":[],"close":[],"volume":[],"timestamp":[]}'
        self.by_date = {"2026-12-10": (wire("2026-12-10"), 200, {}), "2026-12-12": (empty, 200, {}),
                        "2026-12-13": (wire("2026-12-12"), 200, {}), "2026-12-14": (b"", 503, {})}

        def recover_on_retry(request, timeout):
            if request.full_url == dhan.INTRADAY_URL:
                date = json.loads(request.data)["fromDate"][:10]
                if date in self.fetched_dates:
                    self.by_date[date] = wire(date), 200, {}
            return self.mock_response(request, timeout)

        self.upstream.side_effect = recover_on_retry
        result = subprocess.run(["node", str(Path(__file__).with_name("test_ui_smoke.cjs")), self.base, "--range"],
                                capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Range UI smoke passed", result.stdout)
        self.assertEqual(self.fetched_dates, ["2026-12-10", "2026-12-12", "2026-12-13", "2026-12-14",
                                              "2026-12-12", "2026-12-13", "2026-12-14"])

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_ui_through_real_http_server_with_mocked_dhan(self):
        result = subprocess.run(["node", str(Path(__file__).with_name("test_ui_smoke.cjs")), self.base, "--dhan"],
                                capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Dhan UI smoke passed", result.stdout)
        self.assertEqual(self.upstream.call_count, 3)
        self.assertEqual(self.counts(), (1, 2, 756, 0, 1, 1))
