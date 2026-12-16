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
import paper_replay as paper
import research_backtest as daily
import strategy_compare as compare
from test_multi_session_research import seed
from test_strategy_compare import DAY, EXECUTION, FIELDS, FLAT, PRICES, STRATEGIES


class PaperReplayTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "paper.sqlite"
        self.store = Store(self.path)
        self.enterContext(patch.object(dhan_chart, "today_ist", return_value=dt.date(2026, 12, 14)))
        upstream = self.enterContext(patch("mcx_option_session.read_dhan", side_effect=AssertionError("Replay is offline")))
        self.addCleanup(upstream.assert_not_called)

    def request(self, key, **changes):
        return {**FIELDS, **EXECUTION, "session_id": key, "session": DAY, "strategy": STRATEGIES[0],
                "loss_limit": "20", **changes}

    def advance(self, run, command="step", *, store=None):
        return paper.control(store or self.store, {"id": run["id"], "revision": run["state"]["revision"], "command": command})

    def step(self, run, count):
        for _ in range(count):
            run = self.advance(run)
        return run

    def drain(self, run):
        while run["state"]["status"] not in paper.TERMINAL:
            run = self.advance(run, "step" if run["state"]["status"] == "paused" else "tick")
        return run

    def start_http(self):
        http = server(self.path, 0)
        worker = threading.Thread(target=http.serve_forever, daemon=True)
        worker.start()
        return http, worker, f"http://127.0.0.1:{http.server_port}"

    def test_every_strategy_reconciles_signal_entry_exit_and_costs_at_cutoff(self):
        key = seed(self.store, DAY, prices=PRICES)
        baseline = daily.run(self.store, {**EXECUTION, "session_id": key, "lookback": 2})
        comparison = compare.run(self.store, {**FIELDS, **EXECUTION, "start": DAY, "end": DAY, "strategies": STRATEGIES})
        for strategy in STRATEGIES:
            with self.subTest(strategy=strategy["id"]):
                run = self.drain(paper.start(self.store, self.request(key, strategy=strategy)))
                state = run["state"]
                trade, = state["trades"]
                self.assertEqual(state["clock"], DAY + "T09:06:00+05:30")
                self.assertEqual(state["cursor"], 13)
                self.assertIsNone(state["position"])
                self.assertEqual(state["parity"]["status"], "matched")
                self.assertEqual(state["trades"], comparison["result"]["strategies"][strategy["id"]]["days"][0]["trades"])
                self.assertEqual(trade["signal_completed"], state["entry"]["entry_time"])
                self.assertEqual(run["input_hash"], baseline["input_hash"])
                if strategy["id"] == compare.BASELINE:
                    self.assertEqual(state["trades"], baseline["result"]["trades"])

    def test_open_event_reveals_only_open_and_closed_signal_waits_for_next_event(self):
        key = seed(self.store, DAY, prices=PRICES)
        run = self.advance(paper.start(self.store, self.request(key)))
        opened, = run["events"]
        self.assertEqual((opened["kind"], opened["price"], opened["at"]), ("bar_open", "10", f"{DAY}T09:00:00+05:30"))
        self.assertNotIn("rows", run)
        self.assertIsNone(run["state"]["signal"])
        self.assertIsNone(run["state"]["entry"])
        run = self.step(run, 5)
        signal = run["state"]["signal"]
        self.assertEqual(signal["signal_close"], "14")
        self.assertEqual(signal["signal_completed"], f"{DAY}T09:03:00+05:30")
        self.assertEqual(run["state"]["pending"], signal)
        self.assertIsNone(run["state"]["position"])
        run = self.advance(run)
        self.assertEqual(run["state"]["position"]["entry_bar_open"], "14")
        self.assertEqual(run["events"][-2]["price"], "14")
        self.assertEqual(run["events"][-1]["kind"], "buy")
        self.assertEqual(run["state"]["trades"], [])

    def test_stop_cancels_pending_and_preserves_unresolved_filled_position(self):
        key = seed(self.store, DAY, prices=PRICES)
        before_fill = self.step(paper.start(self.store, self.request(key)), 6)
        stopped = paper.control(self.store, {"id": before_fill["id"], "revision": 0, "command": "stop"})
        self.assertEqual(stopped["state"]["status"], "stopped")
        self.assertIsNone(stopped["state"]["pending"])
        self.assertIsNone(stopped["state"]["position"])
        self.assertEqual([e["kind"] for e in stopped["events"][-2:]], ["entry_cancelled", "stop"])
        with self.assertRaisesRegex(daily.BacktestError, "must be paused"):
            self.advance(stopped)
        after_fill = self.step(paper.start(self.store, self.request(key)), 7)
        stopped = self.advance(after_fill, "stop")
        self.assertEqual(stopped["state"]["position"], after_fill["state"]["position"])
        self.assertIn("unresolved", stopped["events"][-1]["reason"])
        self.assertEqual(stopped["state"]["trades"], [])
        self.assertEqual(self.advance(stopped, "stop"), stopped)
        self.assertEqual(paper.view(self.store, stopped["id"])["state"], stopped["state"])

    def test_loss_gate_cancels_at_entry_cost_threshold_and_flags_realized_loss(self):
        key = seed(self.store, DAY, prices=PRICES[:-1] + [(12, 13, 11, 12)])
        rejected = self.drain(paper.start(self.store, self.request(key, loss_limit="0.70")))
        self.assertEqual(rejected["state"]["risk_trigger"]["phase"], "entry_costs")
        self.assertEqual(rejected["state"]["risk_trigger"]["net_per_unit"], "-0.7")
        self.assertIsNone(rejected["state"]["entry"])
        self.assertEqual(rejected["state"]["trades"], [])
        self.assertEqual(rejected["state"]["parity"]["status"], "risk_gate")
        closed = self.drain(paper.start(self.store, self.request(key, loss_limit="2")))
        self.assertEqual(closed["state"]["risk_trigger"]["phase"], "realized")
        self.assertEqual(closed["state"]["trades"][0]["net_per_unit"], "-2.7")
        self.assertIsNone(closed["state"]["position"])

    def test_continuity_contract_stale_and_conflicting_duplicate_events(self):
        key = seed(self.store, DAY, prices=PRICES)
        pending = self.step(paper.start(self.store, self.request(key)), 6)
        with closing(self.store.db()) as db:
            inputs, state = paper.read(db, pending["id"])
        previous = paper.market_event(inputs, 5)
        self.assertEqual(paper.apply_event(state, inputs, previous), [])
        self.assertEqual(state, pending["state"])
        next_event = paper.market_event(inputs, 6)
        for event, reason in (({**previous, "price": ["0"] * 4}, "Conflicting duplicate"),
                              ({**next_event, "contract": {**next_event["contract"], "strike": "399"}}, "does not match"),
                              (paper.market_event(inputs, 7), "Continuity"),
                              ({**next_event, "at": f"{DAY}T09:02:00+05:30"}, "Stale"),
                              ({**next_event, "price": "200"}, "conflicts with")):
            with self.subTest(reason=reason):
                attempted = state.copy()
                emitted = paper.apply_event(attempted, inputs, event)
                self.assertIn(reason, emitted[-1]["reason"])
                self.assertEqual(attempted["status"], "blocked")
                self.assertIsNone(attempted["pending"])
                self.assertIsNone(attempted["position"])
                self.assertEqual(attempted["cursor"], 6)
                self.assertEqual(paper.apply_event(attempted, inputs, next_event), [])

    def test_start_rejects_wrong_contract_date_gap_cutoff_and_wrong_source(self):
        key = seed(self.store, DAY, prices=PRICES)
        for change in ({"strike": "999"}, {"session": "2026-12-11"}, {"cutoff": "09:07"}, {"loss_limit": "0"}):
            with self.subTest(change=change), self.assertRaises(daily.BacktestError):
                paper.start(self.store, self.request(key, **change))
        gap = seed(self.store, "2026-12-11", prices=PRICES, missing=(3,))
        with self.assertRaisesRegex(daily.BacktestError, "Gap"):
            paper.start(self.store, self.request(gap, session="2026-12-11"))
        other = seed(self.store, DAY, prices=PRICES, source="SYNTHETIC")
        with self.assertRaisesRegex(daily.BacktestError, "exact NATGASMINI Dhan"):
            paper.start(self.store, self.request(other))

    def test_no_trade_at_cutoff_collision_and_no_cross_session_carry(self):
        key = seed(self.store, DAY, prices=FLAT[:5] + [(10, 14, 8, 13), (13, 14, 12, 13)])
        seed(self.store, "2026-12-11", prices=PRICES)
        run = self.drain(paper.start(self.store, self.request(key)))
        self.assertEqual(run["state"]["parity"]["status"], "matched")
        self.assertEqual(run["state"]["parity"]["trades"], 0)
        self.assertIsNone(run["state"]["signal"])
        self.assertIsNone(run["state"]["position"])
        self.assertTrue(all(e["at"].startswith(DAY) for e in run["events"]))

    def test_http_pause_restart_around_fill_duplicate_delivery_and_offline_verification(self):
        key = seed(self.store, DAY, prices=PRICES)
        http, thread, base = self.start_http()

        def stop_server():
            http.shutdown()
            http.server_close()
            thread.join(timeout=5)

        self.addCleanup(stop_server)

        def call(route, data, status=200):
            request = Request(base + "/api/research-paper-" + route, data=json.dumps(data).encode(),
                              headers={"Origin": base, "Content-Type": "application/json"})
            try:
                response = urlopen(request, timeout=5)
            except HTTPError as exc:
                response = exc
            with response:
                self.assertEqual(response.status, status)
                self.assertEqual(response.headers["Cache-Control"], "no-store")
                return json.load(response)

        run = call("start", self.request(key))
        replay_id = run["id"]
        run = self.step(run, 6)
        rev = run["state"]["revision"]
        call("control", {"id": replay_id, "revision": rev, "command": "tick"}, 409)
        stop_server()
        http, thread, base = self.start_http()
        reopened = call("view", {"id": replay_id})
        self.assertTrue(reopened["verified"])
        self.assertEqual(reopened["state"], run["state"])
        running = call("control", {"id": replay_id, "revision": rev, "command": "resume"})
        fill = {"id": replay_id, "revision": running["state"]["revision"], "command": "tick"}
        filled = call("control", fill)
        stop_server()
        http, thread, base = self.start_http()
        self.assertEqual(call("control", fill), filled)
        self.assertEqual(sum(e["kind"] == "buy" for e in filled["events"]), 1)
        call("control", {**fill, "command": "pause"}, 409)
        paused = call("control", {"id": replay_id, "revision": filled["state"]["revision"], "command": "pause"})
        with patch.object(dhan_chart, "today_ist", return_value=dt.date(2030, 1, 1)):
            finished = self.drain(paused)
        with closing(self.store.db()) as db, db:
            db.execute("delete from dhan_minute_bars")
            db.execute("delete from dhan_minute_sessions")
        self.assertEqual(call("view", {"id": replay_id})["state"], finished["state"])
        with closing(self.store.db()) as db, db:
            db.execute("update research_paper_events set events='[]' where replay_id=? and revision=1", (replay_id,))
        self.assertIn("journal differs", call("view", {"id": replay_id}, 409)["error"])

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_browser_like_ui_steps_stops_and_reopens(self):
        seed(self.store, DAY, prices=PRICES)
        http, thread, base = self.start_http()
        self.addCleanup(thread.join, 3)
        self.addCleanup(http.server_close)
        self.addCleanup(http.shutdown)
        result = subprocess.run(["node", str(Path(__file__).with_name("test_ui_smoke.cjs")), base, "--paper"],
                                capture_output=True, text=True, encoding="utf-8", timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Offline paper UI smoke passed", result.stdout)
