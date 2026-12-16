import datetime as dt
import json
import shutil
import sqlite3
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
import research_validation as validation
import strategy_compare as compare
from test_multi_session_research import seed
from test_strategy_compare import FIELDS, FLAT, PRICES, STRATEGIES


def window(start, end, days=1, trades=1):
    return {"start": f"2026-12-{start:02}", "end": f"2026-12-{end:02}", "min_days": days, "min_trades": trades}


PREVIEW = {**FIELDS, "cutoff": "09:06", "round_trip_fee": "0.30", "slippage_per_fill": "0.20",
           "development": window(1, 1), "strategy": STRATEGIES[0]}
PLAN = {**PREVIEW, "holdout": window(3, 6, 2), "stress": {"round_trip_fee": "0.60", "slippage_per_fill": "0.20"},
        "thresholds": {"min_base_net": "0", "min_stress_net": "0", "max_drawdown": "10", "max_losing_streak": 3},
        "mode": "fresh", "attested": True, "seen_dates": []}


class ValidationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = Store(Path(temp.name) / "validation.sqlite")
        self.enterContext(patch.object(dhan_chart, "today_ist", return_value=dt.date(2026, 12, 14)))
        upstream = self.enterContext(patch("mcx_option_session.read_dhan", side_effect=AssertionError("Validation is offline")))
        self.addCleanup(upstream.assert_not_called)

    def seed(self, day, **kwargs):
        return seed(self.store, f"2026-12-{day:02}", **{"prices": PRICES, **kwargs})

    def start_http(self):
        http = server(self.store.path, 0)
        threading.Thread(target=http.serve_forever, daemon=True).start()
        self.addCleanup(http.server_close)
        self.addCleanup(http.shutdown)
        return f"http://127.0.0.1:{http.server_port}"

    def test_pass_with_price_only_sql_common_signals_and_missing_gap_or_no_trade_days(self):
        self.seed(1)
        self.seed(3)
        self.seed(4, prices=FLAT)
        self.seed(6, missing=(3,))
        real_db = self.store.db

        def price_only_db():
            def authorizer(action, table, column, _database, _trigger):
                if action == sqlite3.SQLITE_READ and table == "dhan_minute_bars" and column in {"volume_raw", "volume_lots"}:
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            db = real_db()
            db.set_authorizer(authorizer)
            return db

        with patch.object(self.store, "db", price_only_db):
            preview = validation.preview(self.store, PREVIEW)
            self.assertEqual([d["session"] for d in preview["coverage"]], ["2026-12-01"])
            frozen = validation.freeze(self.store, PLAN)
            self.assertFalse(frozen["has_report"])
            self.assertNotIn("result", frozen)
            with self.assertRaisesRegex(daily.BacktestError, "not saved"):
                validation.report_view(self.store, frozen["id"])
            report = validation.evaluate(self.store, frozen["id"])
        result = report["result"]
        self.assertEqual(result["verdict"], "PASS")
        self.assertEqual(report["plan_hash"], frozen["plan_hash"])
        self.assertTrue(all(c["met"] for c in result["sample_checks"] + result["performance_checks"]))
        coverage = result["holdout"]["coverage"]
        self.assertIn("No saved snapshot", coverage[2]["reasons"][0])
        self.assertIn("contiguous", coverage[3]["reasons"][0])
        self.assertIsNone(coverage[2]["snapshot_hash"])
        self.assertRegex(coverage[3]["snapshot_hash"], r"^[a-f0-9]{64}$")
        base, stress = [result["holdout"]["scenarios"][s] for s in ("base", "stress")]
        for series in (base, stress):
            self.assertEqual([d["status"] for d in series["days"]], ["traded", "no_trade", "skipped", "skipped"])
            self.assertEqual([d["trade_count"] for d in series["days"]], [1, 0, None, None])
        bt, = base["days"][0]["trades"]
        st, = stress["days"][0]["trades"]
        for field in ("signal_candle", "entry_time", "exit_time", "entry_bar_open", "exit_bar_open", "gross_per_unit"):
            self.assertEqual(bt[field], st[field])
        self.assertEqual((bt["net_per_unit"], st["net_per_unit"]), ("2.3", "2.0"))
        for key in ("research_validation_plans", "research_validation_reports"):
            with closing(self.store.db()) as db:
                row = db.execute(f"select * from {key}").fetchone()
                self.assertNotIn("0.123456789012345678901", str(row))

    def test_fails_only_stressed_net_when_explicit_higher_fee_crosses_threshold(self):
        self.seed(1)
        self.seed(3)
        plan = validation.freeze(self.store, {**PLAN, "holdout": window(3, 3),
            "stress": {**PLAN["stress"], "round_trip_fee": "4"}})
        result = validation.evaluate(self.store, plan["id"])["result"]
        self.assertEqual(result["verdict"], "FAIL")
        misses = [c for c in result["performance_checks"] if not c["met"]]
        self.assertEqual(misses, [{"label": "Stress net per price unit", "actual": "-1.4", "bound": "at least", "limit": "0", "met": False}])

    def test_drawdown_and_losing_streak_across_one_no_trade_day(self):
        loss = PRICES[:-1] + [(12, 13, 10, 12)]
        self.seed(1)
        self.seed(3, prices=loss)
        self.seed(4, prices=FLAT)
        self.seed(5, prices=loss)
        self.seed(6, prices=PRICES)
        plan = validation.freeze(self.store, {**PLAN, "thresholds": {"min_base_net": "-10", "min_stress_net": "-10",
            "max_drawdown": "3", "max_losing_streak": 1}})
        result = validation.evaluate(self.store, plan["id"])["result"]
        self.assertEqual(result["verdict"], "FAIL")
        base = result["holdout"]["scenarios"]["base"]
        self.assertEqual(base["summary"]["max_drawdown_per_unit"], "5.4")
        self.assertEqual([d["drawdown_per_unit"] for d in base["days"]], ["2.7", "2.7", "5.4", "3.1"])
        self.assertEqual([d["losing_streak"] for d in base["days"]], [1, 1, 2, 0])
        self.assertEqual(base["summary"]["longest_losing_streak"], 2)
        self.assertEqual({c["label"] for c in result["performance_checks"] if not c["met"]},
            {f"{s} {name}" for s in ("Base", "Stress") for name in ("max drawdown per price unit", "longest losing streak")})

    def test_insufficient_data_from_no_trades_and_never_relaxes_development_or_holdout_minimums(self):
        self.seed(1)
        self.seed(3, prices=FLAT)
        self.seed(4, prices=FLAT)
        plan = validation.freeze(self.store, {**PLAN, "development": window(1, 1, 2)})
        result = validation.evaluate(self.store, plan["id"])["result"]
        self.assertEqual(result["verdict"], "INSUFFICIENT DATA")
        self.assertEqual(result["performance_checks"], [])
        self.assertEqual({(c["label"], c["actual"], c["limit"]) for c in result["sample_checks"] if not c["met"]},
            {("Development eligible days", 1, 2), ("Fresh holdout closed trades", 0, 1)})

    def test_invalid_chronology_or_assumptions_are_rejected_before_freeze(self):
        self.seed(1)
        cases = ({"holdout": window(1, 3)}, {"holdout": window(4, 3)}, {"holdout": window(3, 14)},
                 {"holdout": window(3, 4, 0)}, {"attested": False}, {"mode": "walk-forward"},
                 {"stress": {"round_trip_fee": "0.30", "slippage_per_fill": "0.20"}},
                 {"stress": {"round_trip_fee": "0.29", "slippage_per_fill": "0.30"}},
                 {"seen_dates": ["2026-12-99"]}, {"thresholds": {**PLAN["thresholds"], "max_losing_streak": False}})
        for change in cases:
            with self.subTest(change=change):
                with self.assertRaises((daily.BacktestError, dhan_chart.ChartError)):
                    validation.freeze(self.store, {**PLAN, **change})
        self.assertEqual(validation.state(self.store)["plans"], [])

    def test_known_engineering_and_all_recorded_or_declared_exposures_are_excluded(self):
        self.seed(1)
        for day in (3, 4, 5, 6, 7, 9, 10, 11):
            self.seed(day)
        validation.preview(self.store, {**PREVIEW, "development": window(3, 3)})
        validation.freeze(self.store, {**PLAN, "development": window(4, 4), "holdout": window(5, 5)})
        with closing(self.store.db()) as db:
            key = db.execute("select id from dhan_minute_sessions where session='2026-12-06'").fetchone()[0]
        daily.run(self.store, {"session_id": key, "lookback": 2, "cutoff": "09:06", "round_trip_fee": "0.3", "slippage_per_fill": ".2"})
        settings = {**FIELDS, "lookback": 2, "cutoff": "09:06", "round_trip_fee": "0.3", "slippage_per_fill": ".2"}
        multi.run(self.store, {**settings, "start": "2026-12-07", "end": "2026-12-07"})
        compare.run(self.store, {**{k: v for k, v in settings.items() if k != "lookback"},
                                "start": "2026-12-09", "end": "2026-12-09", "strategies": STRATEGIES})
        plan = validation.freeze(self.store, {**PLAN, "holdout": window(3, 11), "seen_dates": ["2026-12-05"]})
        result = validation.evaluate(self.store, plan["id"])["result"]
        self.assertEqual(result["verdict"], "INSUFFICIENT DATA")
        self.assertEqual([d["session"] for d in result["holdout"]["coverage"]], [f"2026-12-{d:02}" for d in range(3, 12)])
        for day, reason in zip(result["holdout"]["coverage"], ("development preview", "frozen development", "Declared", "Saved Research Backtest",
                "Saved Multi-session", "No saved snapshot", "Saved Strategy Lab", "engineering session", "engineering session")):
            self.assertTrue(any(reason in r for r in day["reasons"]), day)
            self.assertIsNone(day["snapshot_hash"])

    def test_freeze_then_recheck_exposure_and_require_exploratory_for_changed_settings(self):
        self.seed(1)
        self.seed(3)
        request = {**PLAN, "holdout": window(3, 3)}
        first = validation.freeze(self.store, request)
        second = validation.freeze(self.store, request)
        self.assertEqual(first["plan_hash"], second["plan_hash"])
        report = validation.evaluate(self.store, first["id"])
        self.assertEqual(report["result"]["verdict"], "PASS")
        self.assertEqual(validation.evaluate(self.store, first["id"]), report)
        also_seen = validation.evaluate(self.store, second["id"])["result"]
        self.assertEqual(also_seen["verdict"], "INSUFFICIENT DATA")
        self.assertIn("Previously evaluated", also_seen["holdout"]["coverage"][0]["reasons"][0])
        changed = {**request, "thresholds": {**request["thresholds"], "min_base_net": "1"}}
        with self.assertRaisesRegex(daily.BacktestError, "Exploratory plan"):
            validation.freeze(self.store, changed)
        exploratory = validation.freeze(self.store, {**changed, "mode": "exploratory"})
        self.assertNotEqual(exploratory["plan_hash"], first["plan_hash"])
        reopened = validation.evaluate(self.store, exploratory["id"])
        self.assertEqual((reopened["plan"]["mode"], reopened["result"]["verdict"]), ("exploratory", "INSUFFICIENT DATA"))

    def test_http_reopens_on_frozen_inputs_and_rejects_changed_request_or_tampering(self):
        self.seed(1)
        self.seed(3)
        base = self.start_http()

        def call(route, data, status=200):
            request = Request(base + "/api/research-validation-" + route, data=json.dumps(data).encode(),
                              headers={"Origin": base, "Content-Type": "application/json"})
            try:
                response = urlopen(request, timeout=5)
            except HTTPError as exc:
                response = exc
            with response:
                self.assertEqual(response.status, status)
                self.assertEqual(response.headers["Cache-Control"], "no-store")
                return json.load(response)

        call("preview", {**PREVIEW, "holdout": PLAN["holdout"]}, 400)
        plan = call("freeze", {**PLAN, "holdout": window(3, 3)})
        ids = {"id": plan["id"]}
        self.assertEqual(call("plan", ids), plan)
        call("report", ids, 404)
        call("evaluate", {**ids, "thresholds": PLAN["thresholds"]}, 400)
        report = call("evaluate", ids)
        self.assertRegex(report["input_hash"], r"^[a-f0-9]{64}$")
        with closing(self.store.db()) as db, db:
            db.execute("delete from dhan_minute_bars")
            db.execute("delete from dhan_minute_sessions")
        self.assertEqual(call("report", ids), report)
        self.assertEqual(call("evaluate", ids), report)
        with closing(self.store.db()) as db, db:
            db.execute("update research_validation_reports set result='{}'")
        self.assertIn("differs from replay", call("report", ids, 409)["error"])
        with closing(self.store.db()) as db, db:
            db.execute("update research_validation_reports set holdout_inputs='{}'")
        self.assertIn("holdout inputs failed", call("report", ids, 409)["error"])
        with closing(self.store.db()) as db, db:
            db.execute("update research_validation_plans set definition='{}'")
        self.assertIn("plan failed its hash check", call("report", ids, 409)["error"])

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_browser_like_validation_preview_freeze_evaluate_and_reopen(self):
        self.seed(1)
        self.seed(3)
        self.seed(4, prices=FLAT)
        result = subprocess.run(["node", str(Path(__file__).with_name("test_ui_smoke.cjs")), self.start_http(), "--validation"],
                                capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Validation UI smoke passed", result.stdout)
