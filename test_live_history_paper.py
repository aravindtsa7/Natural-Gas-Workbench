import json
import os
from copy import deepcopy
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import unittest
from contextlib import closing, contextmanager
from types import SimpleNamespace
from unittest.mock import patch

from app import Store, server
import acceptance_db
from acceptance_db import APPLICATION_ID, AcceptanceDatabase, IsolationError
import dhan_auth
import dhan_chart
import dhan_live_feed as wire
import live_history_paper as experiment
import live_paper as live
import research_backtest as daily
from test_live_candles import candle, prices
from test_live_paper import (FAKE_CLIENT, FAKE_TOKEN, REQUEST, ROTATED_TOKEN, FakeClock, FakeMarket, FakeSocket,
                             call, instant, wait_for)
from test_live_risk import PaperRun, STOP, TICK


def experimental_request(**overrides):
    return {**REQUEST, "candle_source": experiment.SOURCE, "experimental_confirmed": True, **overrides}


class HistoricalRun(PaperRun):
    def __init__(self, path, **overrides):
        acceptance = AcceptanceDatabase(path.parent / path.stem / path.name)
        try:
            super().__init__(acceptance.path, wire.WEBSOCKET, experimental_request(**overrides),
                             experimental=True, acceptance=acceptance)
        except BaseException:
            acceptance.close()
            raise

    def snapshot(self, when, rows=None, *, requested=None):
        self.clock.current = instant(when)
        batch = dhan_chart.IntradayBatch(prices() if rows is None else rows, instant(requested or when), False)
        self.dashboard.transition(lambda engine, now: engine.history_response(batch, now))

    def signal(self):
        self.snapshot("09:03:00.200")
        self.tick("09:03:01", 1.25, received="09:03:01.100")
        self.snapshot("09:03:01.300")
        return self.state["pending"]

    def buy_historical(self):
        assert self.signal() is not None
        self.tick("09:03:02", 1.3)
        assert self.state["position"] is not None


class ExperimentalHistoryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.counter = 0

    def run_paper(self, **overrides):
        self.counter += 1
        run = HistoricalRun(self.root / f"isolated-{self.counter}.sqlite", **overrides)
        self.addCleanup(run.store.acceptance.close)
        return run

    def test_flag_websocket_confirmation_and_database_isolation(self):
        now = instant("08:59:58")
        with self.assertRaises(daily.BacktestError) as disabled:
            live.settings(experimental_request(), now)
        self.assertEqual(disabled.exception.status, 403)
        for fields in ({"experimental_confirmed": False}, {"transport": wire.REST_QUOTE}):
            with self.subTest(fields=fields), self.assertRaises(daily.BacktestError):
                live.settings(experimental_request(**fields), now, experimental=True)
        normal = self.root / "normal.sqlite"
        with server(normal, 0, experimental_historical_paper=True):
            pass
        original = normal.read_bytes()
        with self.assertRaises(IsolationError):
            AcceptanceDatabase(normal)
        self.assertEqual(normal.read_bytes(), original)
        acceptance = self.root / "private" / "acceptance.sqlite"
        with self.assertRaises(ValueError):
            server(None, 0, acceptance_db=acceptance)
        self.assertFalse(acceptance.exists())
        with server(None, 0, acceptance_db=acceptance, experimental_historical_paper=True):
            pass
        with self.assertRaises(IsolationError):
            server(acceptance, 0)
        with self.assertRaises(IsolationError):
            live.Dashboard(Store(normal), experimental=True)
        with closing(AcceptanceDatabase(acceptance)) as isolated, closing(isolated.connect()) as db:
            self.assertEqual(db.execute("pragma application_id").fetchone(), (APPLICATION_ID,))

    def test_replaced_database_after_server_start_cannot_receive_a_run(self):
        normal = self.root / "ordinary.sqlite"
        Store(normal)
        original = normal.read_bytes()
        target = self.root / "acceptance" / "experiment.sqlite"
        clock = FakeClock()
        with server(None, 0, acceptance_db=target, experimental_historical_paper=True, live_clock=clock,
                    live_feed=FakeMarket(clock).feed, auth=SimpleNamespace(configured=True)) as http:
            host = f"http://127.0.0.1:{http.server_port}"
            worker = threading.Thread(target=http.serve_forever, daemon=True)
            worker.start()
            try:
                self.assertTrue(call(host, "state")["experimental_historical_paper"])
                old = self.root / "original-acceptance.sqlite"
                target.replace(old)
                normal.replace(target)
                with patch.object(live.Dashboard, "run") as worker_start:
                    call(host, "start", experimental_request(), status=503)
                worker_start.assert_not_called()
                self.assertEqual(target.read_bytes(), original)
                with closing(sqlite3.connect(old)) as db:
                    self.assertEqual(db.execute("select count(*) from research_live_paper_runs").fetchone(), (0,))
            finally:
                http.shutdown()
                worker.join()

    def test_opened_connection_is_validated_before_schema_or_write(self):
        for replace_path in (False, True):
            with self.subTest(replace_path=replace_path):
                parent = self.root / str(replace_path)
                parent.mkdir()
                normal = parent / "normal.sqlite"
                Store(normal)
                ordinary = normal.read_bytes()
                target = parent / "acceptance" / "experiment.sqlite"
                real_open = sqlite3.connect
                opened = []

                def open_wrong_database(url, **options):
                    if replace_path:
                        target.replace(parent / "moved.sqlite")
                        normal.replace(target)
                    else:
                        url = normal.as_uri() + "?mode=rw"
                    connection = real_open(url, **options)
                    opened.append(connection)
                    return connection

                with closing(AcceptanceDatabase(target)) as isolated:
                    with patch.object(acceptance_db.sqlite3, "connect", side_effect=open_wrong_database):
                        with self.assertRaises(IsolationError):
                            Store(target, acceptance=isolated)
                    self.assertEqual(len(opened), 1)
                    with self.assertRaises(sqlite3.ProgrammingError):
                        opened[0].execute("pragma application_id")
                    with self.assertRaises(IsolationError):
                        isolated.connect()
                self.assertEqual((target if replace_path else normal).read_bytes(), ordinary)

    def test_identity_marker_alias_and_sidecar_changes_fail_closed(self):
        for kind in ("database marker", "external marker", "hard link", "journal symlink", "rename"):
            with self.subTest(kind=kind):
                parent = self.root / kind.replace(" ", "-")
                parent.mkdir()
                target = parent / "private" / "experimental.sqlite"
                with closing(AcceptanceDatabase(target)) as isolated:
                    if kind == "database marker":
                        with closing(sqlite3.connect(target)) as db, db:
                            db.execute(f"update {acceptance_db.TABLE} set authorization='fixture-marker-mismatch'")
                    elif kind == "external marker":
                        if os.name == "nt":
                            # Windows protects the open marker with an exclusive byte-range lock.
                            with self.assertRaises(OSError):
                                with isolated.marker_path.open("r+b", buffering=0) as marker:
                                    marker.write(b"!")
                            continue
                        isolated.marker_path.write_text("{}")
                    elif kind == "hard link":
                        os.link(target, parent / "hard-link.sqlite")
                    elif kind == "journal symlink":
                        outside = parent / "outside"
                        outside.write_text("fixture")
                        try:
                            target.with_name(target.name + "-journal").symlink_to(outside)
                        except OSError:
                            continue
                    else:
                        target.rename(parent / "renamed.sqlite")
                    with self.assertRaises(IsolationError):
                        isolated.connect()

    def test_sparse_websocket_causal_entry_and_sampled_cutoff_exit_without_intrabar_risk(self):
        run = self.run_paper()
        pending = run.signal()
        self.assertEqual(pending["deadline"], instant("09:03:05").isoformat())
        self.assertEqual(pending["signal"]["reference"]["observed_price"], "1.25")
        self.assertEqual([row["prices"][3] for row in pending["signal"]["strategy_candles"]], ["100", "101", "110"])
        run.tick("09:03:01", 1.25, received="09:03:01.400")
        self.assertIsNone(run.state["position"])
        run.tick("09:03:02", 1.25)
        self.assertEqual(run.state["position"]["modeled_entry"], "1.30")
        for when in ("09:04:01", "09:05:01", "09:06:01"):
            run.tick(when, 1.5)
        audit = run.export()
        trade, = audit["state"]["trades"]
        self.assertEqual(trade["exit_reason"], "cutoff")
        self.assertEqual(trade["exit"]["observed_price"], "1.5")
        self.assertNotIn("normalized_price", trade["entry"])
        self.assertNotIn("bar_completed", [event["kind"] for event in audit["events"]])

    def test_grid_stop_and_percentage_target_reuse_approved_admission(self):
        for raw, reason in ((1.05, "stop_loss"), (1.5, "take_profit")):
            with self.subTest(reason=reason):
                run = self.run_paper(intrabar_risk={"stop_loss": STOP, "take_profit": {"unit": "percent", "value": "10"}})
                run.buy_historical()
                run.tick("09:03:03", raw)
                audit = run.export()
                trade, = audit["state"]["trades"]
                self.assertEqual(trade["entry"]["normalized_price"], "1.3")
                self.assertNotEqual(trade["entry"]["observed_price"], "1.3")
                self.assertEqual(trade["exit_reason"], reason)
                exit_event, = [e for e in audit["events"] if e["kind"] == "exit"]
                self.assertLess(exit_event["admitted_at"], instant("09:06:00").isoformat())
                self.assertTrue(any(e["kind"] == "risk_commit_completion" for e in audit["events"]))

    def test_two_responses_and_fresh_generation_required(self):
        run = self.run_paper()
        run.snapshot("09:03:00.200", requested="09:02:59.900")
        run.snapshot("09:03:00.600")
        run.tick("09:03:01", 1.25)
        self.assertIsNone(run.state["pending"])
        run.disconnect("09:03:01.050")
        run.clock.current = instant("09:03:01.100")
        run.dashboard.transition(lambda engine, now: engine.connected(now))
        run.snapshot("09:03:01.300")
        self.assertIsNone(run.state["pending"])
        run.tick("09:03:02", 1.25)
        run.snapshot("09:03:02.300")
        self.assertEqual(run.state["pending"]["signal"]["reference"]["generation"], 2)
        run.dashboard.stop(run.key)
        self.assertTrue(run.export()["verified"])

    def test_predecision_and_inflight_commit_trades_are_rejected(self):
        run = self.run_paper()
        run.snapshot("09:03:00.100")
        run.tick("09:03:00", 1.2, received="09:03:00.200")
        at = instant("09:03:01.100")
        observed = instant("09:03:02.100")
        with patch.object(run.clock, "now", side_effect=[at, observed]):
            run.snapshot("09:03:01.100")
        run.tick("09:03:01", 1.25, received="09:03:02.200")
        run.tick("09:03:02", 1.25, received="09:03:02.300")
        self.assertIsNone(run.state["position"])
        run.tick("09:03:03", 1.25)
        run.dashboard.stop(run.key)
        audit = run.export()
        entry, = [e for e in audit["events"] if e["kind"] == "entry"]
        self.assertEqual(entry["signal_commit_observed_at"], observed.isoformat())
        self.assertEqual(sum(e["kind"] == "historical_entry_rejected" for e in audit["events"]), 2)

    def test_fill_decision_and_receipt_must_both_meet_five_second_deadline(self):
        run = self.run_paper(observation_window=20)
        run.signal()
        run.tick("09:03:05", 1.25)
        self.assertIsNotNone(run.state["position"])
        run.dashboard.stop(run.key)
        self.assertTrue(run.export()["verified"])
        for receipt, evaluation in (("09:03:05.000001", "09:03:05.000001"), ("09:03:05", "09:03:05.000001")):
            with self.subTest(receipt=receipt):
                run = self.run_paper(observation_window=20)
                run.signal()
                with patch.object(run.dashboard.engine, "decision_clock", side_effect=[instant(receipt), instant(evaluation)]):
                    run.tick("09:03:05", 1.25, received=receipt)
                self.assertIsNone(run.state["position"])
                run.dashboard.stop(run.key)
                self.assertTrue(run.export()["verified"])

    def test_material_revision_cancels_and_restabilized_signal_keeps_deadline(self):
        run = self.run_paper()
        initial = run.signal()["signal"]
        updated = [*prices()[:2], candle("09:02:00", 112)]
        run.snapshot("09:03:02.100", updated)
        self.assertIsNone(run.state["pending"])
        run.tick("09:03:02", 1.25, received="09:03:02.200")
        self.assertIsNone(run.state["position"])
        run.snapshot("09:03:03.200", updated)
        pending = run.state["pending"]
        self.assertEqual(pending["deadline"], initial["entry_deadline"])
        self.assertNotEqual(pending["signal"]["strategy_candles"], initial["strategy_candles"])
        run.tick("09:03:04", 1.25)
        run.dashboard.stop(run.key)
        self.assertTrue(run.export()["verified"])

    def test_volume_only_revision_preserves_pending_and_late_material_revision_cannot_rearm(self):
        for material in (False, True):
            with self.subTest(material=material):
                run = self.run_paper()
                original = run.signal()
                updated = [*prices()[:2], candle("09:02:00", 112 if material else 110, volume=2)]
                run.snapshot("09:03:03.100", updated)
                if material:
                    self.assertIsNone(run.state["pending"])
                    run.snapshot("09:03:05.100", updated)
                    self.assertIsNone(run.state["pending"])
                else:
                    self.assertEqual(run.state["pending"], original)
                    run.tick("09:03:04", 1.25)
                    self.assertIsNotNone(run.state["position"])
                    self.assertEqual(run.state["position"]["signal"]["strategy_candles"][-1]["volume"], "1")
                run.dashboard.stop(run.key)
                audit = run.export()
                rejection = [event for event in audit["events"] if event["kind"] == "historical_signal_rejected"]
                self.assertEqual(bool(rejection), material)

    def test_failed_poll_requires_two_new_consistent_reads_before_entry(self):
        run = self.run_paper()
        run.snapshot("09:03:00.200")
        run.tick("09:03:01", 1.25)
        run.clock.current = instant("09:03:01.050")
        run.dashboard.transition(lambda engine, now: engine.history_failure(now, "Fixture poll failed."))
        run.snapshot("09:03:01.300")
        self.assertIsNone(run.state["pending"])
        run.snapshot("09:03:02.100")
        self.assertIsNotNone(run.state["pending"])
        run.dashboard.stop(run.key)
        self.assertTrue(run.export()["verified"])

    def test_in_position_revision_flags_frozen_inputs_and_allows_risk_exit(self):
        run = self.run_paper(intrabar_risk={"stop_loss": STOP, "take_profit": None})
        run.buy_historical()
        original = run.state["position"]
        run.snapshot("09:03:02.100", [prices()[0], candle("09:01:00", 99), prices()[2]])
        run.snapshot("09:03:02.300", [candle("09:00:00", 99), candle("09:01:00", 99), prices()[2]])
        self.assertEqual(original, run.state["position"])
        run.tick("09:03:03", 1.05)
        audit = run.export()
        self.assertEqual(audit["state"]["history"]["revised_inputs"],
                         [instant("09:00:00").isoformat(), instant("09:01:00").isoformat()])
        self.assertEqual(audit["state"]["trades"][0]["signal"], original["signal"])

    def test_inflight_revision_serializes_with_fill_and_stop(self):
        for stop_first in (False, True):
            with self.subTest(stop_first=stop_first):
                run = self.run_paper()
                run.signal()
                engine = run.dashboard.engine
                entered, release = threading.Event(), threading.Event()
                def fetch(*args, **kwargs):
                    entered.set()
                    if not release.wait(3):
                        raise AssertionError("Release the controlled provider response")
                    return dhan_chart.IntradayBatch([], instant("09:03:01.400"), False)

                with patch.object(dhan_chart, "read_intraday", side_effect=fetch):
                    worker = threading.Thread(target=run.dashboard.run_history,
                                              args=(None, engine, run.dashboard.stopped), daemon=True)
                    worker.start()
                    try:
                        self.assertTrue(entered.wait(2))
                        if stop_first:
                            run.dashboard.stop(run.key)
                            run.tick("09:03:02", 1.25)
                        else:
                            run.tick("09:03:02", 1.25)
                            original = run.state["position"]
                            self.assertIsNotNone(original)
                    finally:
                        release.set()
                    if not stop_first:
                        wait_for(lambda: run.state["history"]["invalidated_fill"])
                        self.assertEqual(run.state["position"], original)
                        run.dashboard.stop(run.key)
                    worker.join(timeout=3)
                    self.assertFalse(worker.is_alive())
                audit = run.export()
                self.assertEqual(audit["state"]["history"]["invalidated_fill"], not stop_first)
                if stop_first:
                    self.assertIsNone(audit["state"]["position"])
                else:
                    self.assertEqual(audit["state"]["intrabar"]["status"], "unresolved")

    def test_token_rotation_cancels_pending_and_rejects_recovery_tick_before_subscription(self):
        clock = FakeClock()
        market = FakeMarket(clock)
        accounts = [SimpleNamespace(client_id=FAKE_CLIENT, token=FAKE_TOKEN)]
        tokens = []

        @contextmanager
        def connect(_, token):
            tokens.append(token)
            socket = FakeSocket(market)
            try:
                yield socket
            finally:
                socket.ack()

        auth = SimpleNamespace(configured=True, get=lambda **_: accounts[0],
                               refresh_due=lambda current: current != accounts[0], verified=lambda _: None)
        feed = wire.Feed(connect, lambda _: self.fail("Verified plan must pin the contract"), lambda: True)
        acceptance = AcceptanceDatabase(self.root / "rotation" / "rotation.sqlite")
        self.addCleanup(acceptance.close)
        store = Store(acceptance.path, acceptance=acceptance)
        dashboard = live.Dashboard(store, feed, clock, auth=auth, experimental=True)
        self.addCleanup(dashboard.shutdown)
        with patch.object(dashboard, "run_history"), patch.object(dhan_chart, "verified_tick_metadata", return_value=TICK):
            key = dashboard.start(experimental_request(intrabar_risk={"stop_loss": STOP, "take_profit": None}))["id"]
            wait_for(lambda: dashboard.view(key, verify=False)["state"]["connected"])
            def historical(at, rows):
                clock.current = instant(at)
                dashboard.transition(lambda engine, now: engine.history_response(dhan_chart.IntradayBatch(rows, now, False), now))

            historical("09:03:00.200", prices())
            market.tick("09:03:01", 1.25)
            historical("09:03:01.300", prices())
            self.assertIsNotNone(dashboard.engine.state["pending"])
            clock.current = instant("09:03:02.200")
            accounts[0] = SimpleNamespace(client_id=FAKE_CLIENT, token=ROTATED_TOKEN)
            wait_for(lambda: dashboard.engine.state["intrabar"]["generation"] == 2)
            self.assertIsNone(dashboard.engine.state["pending"])
            market.tick("09:03:02", 1.25, received="09:03:02.300")
            historical("09:03:02.500", prices())
            self.assertIsNone(dashboard.engine.state["pending"])
            dashboard.stop(key)
        audit = dashboard.view(key, export=True)
        self.assertFalse(audit["state"]["trades"])
        self.assertEqual(tokens, [FAKE_TOKEN, ROTATED_TOKEN])
        self.assertNotIn(ROTATED_TOKEN, json.dumps(audit))

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_isolated_http_server_exposes_experiment_and_validates_confirmation(self):
        clock = FakeClock()
        market = FakeMarket(clock)
        auth = dhan_auth.DhanAuth(FAKE_CLIENT, FAKE_TOKEN, directory=self.root / "auth")
        path = self.root / "http-acceptance" / "http-acceptance.sqlite"
        with server(None, 0, live_feed=market.feed, live_clock=clock, auth=auth, acceptance_db=path,
                    experimental_historical_paper=True) as http:
            base = f"http://127.0.0.1:{http.server_port}"
            worker = threading.Thread(target=http.serve_forever, daemon=True)
            worker.start()
            try:
                self.assertIs(call(base, "state")["experimental_historical_paper"], True)
                call(base, "start", experimental_request(experimental_confirmed=False), status=400)
                result = subprocess.run(["node", str(Path(__file__).with_name("test_ui_smoke.cjs")), base,
                                         "--live-historical-paper"], capture_output=True, text=True, timeout=20)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                audit = call(base, "export", {"id": 1})
                self.assertEqual(audit["plan"]["historical_paper_policy"], experiment.POLICY)
                self.assertFalse(audit["state"]["trades"])
            finally:
                http.shutdown()
                worker.join()

    def test_rehashed_evidence_mutations_fail_verification(self):
        run = self.run_paper()
        run.buy_historical()
        run.dashboard.stop(run.key)
        definition, digest, checkpoint, records = run.journal()
        live.verify_audit(definition, digest, checkpoint, records)
        for kind, field, value in (("historical_snapshot", "requested_at", instant("09:02:59").isoformat()),
                                    ("signal", "strategy_candles", []),
                                    ("entry", "signal_commit_observed_at", instant("09:03:02").isoformat()),
                                    ("entry", "fill_decided_at", instant("09:03:06").isoformat())):
            with self.subTest(field=field):
                tampered, head = [], digest
                for seq, raw, _ in records:
                    frame = json.loads(raw)
                    for event in frame["events"]:
                        if event["kind"] == kind:
                            target = event["signal"] if kind == "signal" else event
                            target[field] = value
                    raw = daily.encode(frame)
                    head = daily.fingerprint(head, raw)
                    tampered.append((seq, raw, head))
                with self.assertRaises(daily.BacktestError):
                    live.verify_audit(definition, digest, checkpoint, tampered)

    def verify_rehashed(self, definition, digest, frames):
        previous, records = digest, []
        for seq, frame in enumerate(frames, 1):
            raw = daily.encode(frame)
            previous = daily.fingerprint(previous, raw)
            records.append((seq, raw, previous))
        live.verify_audit(definition, digest, daily.encode(frames[-1]["state"]), records)

    def test_rehashed_rejected_observation_cannot_become_an_entry(self):
        run = self.run_paper()
        run.snapshot("09:03:00.100")
        run.tick("09:03:00", 1.25, received="09:03:00.200")
        decided, committed = instant("09:03:01.100"), instant("09:03:02.100")
        with patch.object(run.clock, "now", side_effect=[decided, committed]):
            run.snapshot("09:03:01.100")
        run.tick("09:03:02", 1.25, received="09:03:02.200")
        self.assertIsNone(run.state["position"])
        definition, digest, checkpoint, records = run.journal()
        live.verify_audit(definition, digest, checkpoint, records)
        frames = [json.loads(raw) for _, raw, _ in records]
        candidate = frames[-1]
        rejected, = [event for event in candidate["events"] if event["kind"] == "historical_entry_rejected"]
        journal_proof, = [event for event in frames[-2]["events"] if event["kind"] == "historical_signal_commit"]
        self.assertEqual(journal_proof["observed_at"], committed.isoformat())
        sample = rejected["observation"]
        position = {"signal": candidate["state"]["pending"]["signal"], "entry": sample, "modeled_entry": "1.30"}
        candidate["events"].append(dict(kind="entry", at=sample["evaluated_at"], reason="Contradictory fixture",
                                        position=position, fill_decided_at=sample["evaluated_at"],
                                        signal_commit_observed_at=decided.isoformat(), observation_id=sample["observation_id"],
                                        signal_response_id=rejected["signal_response_id"]))
        candidate["state"].update(pending=None, position=position)
        candidate["state"]["intrabar"]["status"] = "monitoring"
        with self.assertRaises(daily.BacktestError):
            self.verify_rehashed(definition, digest, frames)
        run.tick("09:03:03", 1.25)
        run.dashboard.stop(run.key)
        audit = run.export()
        self.assertGreater(audit["state"]["position"]["entry"]["observation_id"], sample["observation_id"])

    def test_rehashed_standalone_signal_cannot_reuse_a_processed_response(self):
        run = self.run_paper()
        run.signal()
        definition, digest, checkpoint, records = run.journal()
        live.verify_audit(definition, digest, checkpoint, records)
        frames = [json.loads(raw) for _, raw, _ in records[:-1]]
        response = frames[-1]
        signal, = [event for event in response["events"] if event["kind"] == "signal"]
        state = deepcopy(response["state"])
        response["events"].remove(signal)
        response["state"]["pending"] = None
        delayed = instant("09:03:01.700").isoformat()
        signal["at"] = signal["signal"]["decided_at"] = delayed
        state["pending"]["signal"] = signal["signal"]
        frames.append(dict(events=[signal], state=state))
        with self.assertRaises(daily.BacktestError):
            self.verify_rehashed(definition, digest, frames)

    def test_loss_gate_precedes_unmodelable_intrabar_levels(self):
        run = self.run_paper(loss_limit="0.20", intrabar_risk={"stop_loss": STOP, "take_profit": None})
        run.signal()
        run.tick("09:03:02", 0.10)
        run.dashboard.stop(run.key)
        audit = run.export()
        self.assertIsNone(audit["state"]["position"])
        self.assertEqual(audit["state"]["risk_trigger"]["phase"], "entry_costs")
        self.assertNotIn("entry", [event["kind"] for event in audit["events"]])

    def test_restabilized_continuity_dependency_sets_signal_availability(self):
        run = self.run_paper()
        deadline = run.signal()["deadline"]
        updated = [prices()[0], candle("09:01:00", 99), prices()[2]]
        run.snapshot("09:03:02.100", updated)
        run.snapshot("09:03:03.100", updated)
        pending = run.state["pending"]
        self.assertEqual(pending["deadline"], deadline)
        evidence = pending["signal"]
        self.assertEqual(evidence["candle_available_at"], instant("09:03:03.100").isoformat())
        self.assertEqual(evidence["strategy_candles"][1]["confirmed_by"], [3, 4])
        self.assertEqual(evidence["strategy_candles"][2]["confirmed_by"], [1, 2])
        run.tick("09:03:04", 1.25)
        run.dashboard.stop(run.key)
        audit = run.export()
        self.assertIsNotNone(audit["state"]["position"])
        self.assertEqual(audit["state"]["history"]["signal_commit"]["observed_at"], evidence["decided_at"])
