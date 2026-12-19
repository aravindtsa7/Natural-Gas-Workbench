import datetime as dt
import json
import sqlite3
from contextlib import closing
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from app import server
import dhan_auth
import dhan_chart
import dhan_live_feed as wire
import live_candles as sources
import live_paper as live
import mcx_option_session as dhan
import research_backtest as daily
from test_live_paper import CONTRACT, FAKE_CLIENT, FAKE_TOKEN, FakeClock, FakeMarket, REQUEST, call, instant, wait_for


def candle(at, price, volume=1):
    return dhan.Candle(instant(at), (Decimal(price),) * 4, Decimal(volume))


def tick(at, price):
    return wire.Tick(CONTRACT.security_id, wire.MCX, instant(at), Decimal(price))


def prices(start="09:00"):
    hours, minutes = start.split(":")
    return [candle(f"{hours}:{int(minutes) + i:02}:00", price) for i, price in enumerate((100, 101, 110))]


def payload(rows, **fields):
    return {**fields, "timestamp": [int(row.timestamp.timestamp()) for row in rows],
            **{field: [row.prices[i] for row in rows] for i, field in enumerate(dhan.PRICES)},
            "volume": [row.raw_volume for row in rows]}


class HistoricalEngineTests(unittest.TestCase):
    def make_engine(self, *, diagnostics=True, age=90, source=sources.HISTORICAL, **options):
        _, plan = live.settings({**REQUEST, "candle_source": source, "diagnostics": diagnostics,
                                 "max_age": age, **options}, instant("08:59:58"))
        engine = live.Observations(plan, instant("08:59:58"))
        engine.connected(instant("08:59:59"))
        return engine

    def feed(self, engine, at, price, received=None):
        return engine.receive_packets([(2, tick(at, price))], instant(received or at), None)

    def history(self, engine, rows, at, requested=None):
        batch = dhan_chart.IntradayBatch(rows, instant(requested or at), False)
        return engine.history_response(batch, instant(at))

    def stabilize(self, engine, rows=None):
        rows = prices() if rows is None else rows
        self.history(engine, rows, "09:03:00.200")
        events = self.history(engine, rows, "09:03:01.300")
        self.assertIn("shadow_signal", [event["kind"] for event in events])
        if engine.plan["diagnostics"]:
            stabilized, = [event for event in events if event["kind"] == "historical_candle"
                           and event["candle"] == instant("09:02:00").isoformat()]
            self.assertEqual(stabilized["state"], "stabilized")
            self.assertEqual(stabilized["first_visible_at"], instant("09:03:00.200").isoformat())
        return engine.state["pending"]["signal"]

    def legacy_fill(self, engine):
        # Seed an already recorded Phase 1C.5A fill. Current historical runs
        # cannot create one, but an existing position must still have its cutoff path.
        self.feed(engine, "09:03:00", 50, "09:03:00.100")
        signal = self.stabilize(engine)
        self.feed(engine, "09:03:02", 51, "09:03:02.500")
        entry = {"trade_at": instant("09:03:02").isoformat(), "observed_at": instant("09:03:02.500").isoformat(),
                 "observed_price": "51", "basis": engine.plan["policy"]["version"]}
        position = {"signal": deepcopy(signal), "entry": entry, "modeled_entry": "51.05"}
        engine.state.update(position=position, pending=None)
        return deepcopy(position)

    def test_sparse_live_feed_evaluates_only_stabilized_history_and_stays_shadow_only(self):
        engine = self.make_engine()
        self.feed(engine, "09:03:00", 48, "09:03:00.100")
        rows = [*prices(), candle("09:03:00", 5000)]
        first = self.history(engine, rows, "09:03:01.250")
        self.assertNotIn("shadow_signal", [event["kind"] for event in first])
        self.assertEqual(engine.history.versions[instant("09:02:00")].state, "provisional")
        self.assertNotIn(instant("09:03:00"), engine.history.versions)
        actions = self.history(engine, rows, "09:03:02.400")
        signal, = [event["signal"] for event in actions if event["kind"] == "shadow_signal"]
        self.assertEqual(signal["signal_candle"], instant("09:02:00").isoformat())
        self.assertEqual(signal["signal_close"], "110")
        self.assertEqual(signal["decided_at"], instant("09:03:02.400").isoformat())
        self.assertEqual(len(signal["strategy_candles"]), 3)
        self.assertEqual(engine.state["history"]["candles"], 3)
        self.assertTrue(engine.state["pending"]["shadow"])

        self.feed(engine, "09:03:01", 55, "09:03:01.450")
        self.feed(engine, "09:03:02", 56, "09:03:02.800")
        actions = self.feed(engine, "09:03:03", 57, "09:03:03.500")
        self.assertNotIn("entry", [event["kind"] for event in actions])
        self.assertIsNone(engine.state["position"])

    def test_request_before_minute_close_and_late_publication_do_not_arm_old_signal(self):
        engine = self.make_engine()
        actions = self.history(engine, prices(), "09:03:01", requested="09:02:59.900")
        self.assertEqual(len(engine.history.versions), 2)
        self.assertNotIn("shadow_signal", [event["kind"] for event in actions])
        actions = self.history(engine, prices(), "09:03:07")
        self.assertIsNone(engine.state["pending"])
        late, = [event for event in actions if event["kind"] == "historical_candle" and event["phase"] == "first_visible"]
        self.assertTrue(late["missed_entry_window"])
        self.assertEqual(late["delay_seconds"], 7)
        missing, = [event for event in actions if event["kind"] == "historical_missing"]
        self.assertEqual(missing["candle"], instant("09:02:00").isoformat())
        self.history(engine, prices(), "09:03:08")
        self.assertIsNone(engine.state["pending"])
        self.feed(engine, "09:04:00", 800)
        new_rows = [*prices(), candle("09:03:00", 130)]
        self.history(engine, new_rows, "09:04:01")
        self.history(engine, new_rows, "09:04:02.100")
        self.assertEqual(engine.state["pending"]["signal"]["signal_candle"], instant("09:03:00").isoformat())

    def test_effective_shadow_deadline_honors_stricter_windows_and_caps_longer_windows(self):
        target = instant("09:02:00").isoformat()
        for configured, effective in ((3, 3), (5, 5), (20, 5)):
            for late in (False, True):
                with self.subTest(configured=configured, late=late):
                    engine = self.make_engine(observation_window=configured)
                    self.assertEqual(engine.plan["observation_window"], configured)
                    self.assertEqual(engine.plan["history_signal_window_seconds"], effective)
                    self.feed(engine, "09:03:01", 52)
                    self.history(engine, prices(), "09:03:01.100")
                    deadline = f"09:03:{effective:02}"
                    observed_at = deadline + ".001" if late else deadline
                    events = self.history(engine, prices(), observed_at)
                    completed, = [event for event in events if event.get("phase") == "stabilized"
                                  and event["candle"] == target]
                    self.assertEqual(completed["missed_entry_window"], late)
                    self.assertEqual(any(event["kind"] == "shadow_signal" for event in events), not late)
                    if late:
                        self.assertIsNone(engine.state["pending"])
                        self.assertTrue(any(event["kind"] == "historical_missing" and event["candle"] == target
                                            for event in events))
                    else:
                        self.assertEqual(engine.state["pending"]["deadline"], instant(deadline).isoformat())
                        self.assertTrue(engine.state["pending"]["shadow"])
                        self.assertEqual(engine.fill(instant("09:03:00"), tick(deadline, 53), instant(deadline)), [])
                        expired = engine.check(instant(deadline + ".001"))
                        self.assertTrue(any(event["kind"] == "entry_cancelled" for event in expired))
                        self.assertIsNone(engine.state["pending"])
                    self.assertIsNone(engine.state["position"])

    def test_twenty_second_window_cannot_arm_a_shadow_signal_at_seven_seconds(self):
        engine = self.make_engine(observation_window=20)
        self.feed(engine, "09:03:01", 52)
        self.history(engine, prices(), "09:03:06")
        events = self.history(engine, prices(), "09:03:07")
        self.assertFalse(any(event["kind"] == "shadow_signal" for event in events))
        self.assertIsNone(engine.state["pending"])
        self.assertTrue(engine.history.stable_trade(instant("09:02:00")))

    def test_missing_and_zero_volume_candles_break_lookback_until_gap_is_filled(self):
        engine = self.make_engine()
        rows = prices()
        zero = [rows[0], candle("09:01:00", 101, volume=0), rows[2]]
        self.history(engine, zero, "09:03:00.200")
        self.history(engine, zero, "09:03:01.300")
        self.assertEqual(engine.state["history"]["candles"], 2)
        self.assertIsNone(engine.state["pending"])
        changed = self.history(engine, rows, "09:03:02.400")
        revision, = [event for event in changed if event["kind"] == "historical_revision"]
        self.assertTrue(revision["material"])
        self.assertIsNone(engine.state["pending"])
        actions = self.history(engine, rows, "09:03:03.500")
        signal, = [event["signal"] for event in actions if event["kind"] == "shadow_signal"]
        self.assertEqual(signal["strategy_candles"][1]["available_at"], instant("09:03:03.500").isoformat())

    def test_eligibility_loss_and_missing_snapshot_cancel_pending(self):
        for replacement in ([prices()[0], prices()[2]], [*prices()[:2], candle("09:02:00", 110, volume=0)]):
            with self.subTest(replacement=replacement):
                engine = self.make_engine()
                self.stabilize(engine)
                actions = self.history(engine, replacement, "09:03:02.400")
                self.assertIn("entry_cancelled", [event["kind"] for event in actions])
                self.assertIsNone(engine.state["pending"])
                self.history(engine, prices(), "09:03:03.500")
                self.assertIsNone(engine.state["pending"])
                restored = self.history(engine, prices(), "09:03:04.600")
                self.assertNotIn("shadow_signal", [event["kind"] for event in restored])
                self.assertEqual(engine.state["history"]["candles"], 3)

    def test_opening_range_defers_when_the_configured_start_candle_is_missing(self):
        strategy = {"id": "opening-range-v1", "parameters": {"window": 2, "session_start": "09:00"}}
        engine = self.make_engine(strategy=strategy, cutoff="09:10", end="09:12")
        self.history(engine, prices("09:01"), "09:04:01")
        self.history(engine, prices("09:01"), "09:04:02.100")
        self.assertIsNone(engine.state["pending"])

    def test_ohlc_revisions_recalculate_within_window_and_never_rearm_same_version(self):
        engine = self.make_engine()
        self.stabilize(engine)
        weak = prices()
        weak[2] = candle("09:02:00", 99)
        actions = self.history(engine, weak, "09:03:02.000")
        self.assertIn("entry_cancelled", [event["kind"] for event in actions])
        self.assertEqual(engine.history.versions[instant("09:02:00")].state, "revised")
        actions = self.history(engine, weak, "09:03:03.010")
        self.assertIn("no_signal", [event["kind"] for event in actions])
        strong = [*prices()[:2], candle("09:02:00", 113)]
        self.history(engine, strong, "09:03:03.900")
        actions = self.history(engine, strong, "09:03:04.920")
        signal, = [event["signal"] for event in actions if event["kind"] == "shadow_signal"]
        self.assertEqual(signal["signal_close"], "113")
        duplicate = self.history(engine, strong, "09:03:04.950", requested="09:03:04.920")
        self.assertFalse(duplicate)
        self.feed(engine, "09:03:05", 71, "09:03:05.010")
        self.assertIsNone(engine.state["position"])

    def test_only_separate_consistent_responses_can_stabilize_the_same_minute(self):
        engine = self.make_engine()
        self.history(engine, prices(), "09:03:00.200")
        self.history(engine, prices(), "09:03:00.900", requested="09:03:00.200")
        engine.history_failure(instant("09:03:01"), "Historical service unavailable.")
        self.history(engine, prices(), "09:03:01.300")
        self.assertIsNone(engine.state["pending"])
        self.history(engine, prices(), "09:03:02.400")
        self.assertTrue(engine.state["pending"]["shadow"])

    def test_genuine_aws_volume_revision_can_confirm_the_same_strategy_inputs(self):
        fixture_path = Path(__file__).with_name("fixtures") / "dhan_20261218_volume_revision.json"
        fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
        minute = dt.datetime.fromisoformat(fixture["minute"])
        ledger = sources.HistoricalCandles()
        changes = []
        for poll in fixture["polls"]:
            for upd in poll["updates"]:
                row = dhan.Candle(minute, tuple(map(Decimal, upd["ohlc"])), Decimal(upd["volume"]))
            batch = dhan_chart.IntradayBatch([row] if poll["covered"] else [], dt.datetime.fromisoformat(poll["requested_at"]), False)
            result = ledger.ingest(batch, dt.datetime.fromisoformat(poll["parsed_at"]), minute, minute + daily.MINUTE)
            changes.extend((poll["n"], change) for change in result)
        self.assertEqual([(n, c.kind) for n, c in changes],
                         [(892, "first_visible"), (893, "volume_revision"), (893, "stabilized")])
        _, revision = changes[1]
        self.assertEqual((revision.previous.raw_volume, revision.current.raw_volume), (86, 88))
        self.assertEqual(revision.previous.prices, revision.current.prices)
        self.assertTrue(ledger.stable_trade(minute))
        self.assertEqual(ledger.versions[minute].stabilized_at.isoformat(), "2026-12-18T23:40:01.527682+05:30")

    def test_processing_delay_past_the_deadline_discards_the_signal(self):
        engine = self.make_engine()
        self.history(engine, prices(), "09:03:02")
        engine.decision_clock = lambda: instant("09:03:05.100")
        actions = self.history(engine, prices(), "09:03:04.900")
        self.assertIn("late_signal", [event["kind"] for event in actions])
        self.assertIsNone(engine.state["pending"])

    def test_ohlc_revision_after_fill_preserves_original_position_audit_and_cutoff(self):
        engine = self.make_engine(observation_window=20)
        original = self.legacy_fill(engine)
        before_revision = daily.encode(engine.state)
        altered = [*prices()[:2], candle("09:02:00", 99)]
        actions = self.history(engine, altered, "09:03:03")
        review, = [event for event in actions if event["kind"] == "historical_fill_invalidated"]
        self.assertEqual(review["original_entry"], original["entry"])
        self.assertEqual(engine.state["position"], original)
        self.assertTrue(engine.state["history"]["invalidated_fill"])
        changes = self.history(engine, prices(), "09:03:04.100")
        self.assertNotIn("historical_fill_invalidated", [event["kind"] for event in changes])
        self.assertEqual(engine.state["position"], original)
        engine.history_failure(instant("09:03:05"), "Historical service unavailable.")
        self.feed(engine, "09:04:01", 52)
        self.feed(engine, "09:05:01", 53)
        exit_actions = self.feed(engine, "09:06:07", 54)
        self.assertEqual(engine.state["feed"], "Completed")
        trade, = engine.state["trades"]
        self.assertEqual(trade["exit"]["observed_price"], "54")
        self.assertEqual(trade["entry"], original["entry"])
        self.assertEqual(trade["signal"], original["signal"])
        definition = daily.encode(engine.plan)
        digest = daily.fingerprint(live.MODE, definition)
        with closing(sqlite3.connect(":memory:")) as db, db:
            live.init(db)
            run_id = db.execute("insert into research_live_paper_runs(owner,active,plan,plan_hash,checkpoint) "
                                "values ('fixture',1,?,?,?)", (definition, digest, before_revision)).lastrowid
            live.append(db, run_id, digest, json.loads(before_revision), [{"kind": "entry", "position": original}])
            original_record = db.execute("select record,digest from research_live_paper_audit where seq=1").fetchone()
            revised_state = json.loads(before_revision)
            revised_state["history"]["invalidated_fill"] = True
            live.append(db, run_id, digest, revised_state, actions)
            live.append(db, run_id, digest, engine.state, exit_actions)
            journal = db.execute("select seq,record,digest from research_live_paper_audit order by seq").fetchall()
        self.assertEqual(journal[0][1:], original_record)
        live.verify_audit(definition, digest, daily.encode(engine.state), journal)

    def test_stale_or_missing_cutoff_trade_leaves_position_unresolved(self):
        for cutoff_tick in (None, "09:06:06"):
            with self.subTest(cutoff_tick=cutoff_tick):
                engine = self.make_engine(age=20)
                original = self.legacy_fill(engine)
                self.history(engine, [*prices()[:2], candle("09:02:00", 99)], "09:03:03")
                if cutoff_tick:
                    self.feed(engine, cutoff_tick, 90)
                else:
                    engine.check(instant("09:06:06"))
                self.assertFalse(engine.state["active"])
                self.assertEqual(engine.state["position"], original)
                self.assertFalse(engine.state["trades"])

    def test_diagnostics_distinguish_duplicates_stale_and_empty_minutes_and_are_opt_in(self):
        for diagnostics in (True, False):
            with self.subTest(diagnostics=diagnostics):
                engine = self.make_engine(source=sources.OBSERVED, diagnostics=diagnostics, age=20)
                self.feed(engine, "09:00:01", 50)
                self.feed(engine, "09:00:01", 50, "09:00:02")
                self.feed(engine, "09:00:03", 51, "09:00:30")
                engine.sample_pong(.003, instant("09:00:31"))
                before = deepcopy(engine.state["last_trade"])
                self.feed(engine, "09:00:01", 50, "09:00:32")
                self.assertEqual(engine.state["last_trade"], before)
                self.assertIsNotNone(engine.state["transport"]["last_pong"])
                actions = engine.check(instant("09:02:00"))
                coverage = [event for event in actions if event["kind"] == "sampled_minute"]
                if diagnostics:
                    present, missing = coverage
                    self.assertEqual(present["counts"], {"accepted": 1, "duplicate": 2, "stale": 1, "reset": 2})
                    self.assertEqual(present["freshness_counts"], {"fresh": 2, "stale": 2})
                    self.assertEqual(present["duplicate_freshness"], {"fresh": 1, "stale": 1})
                    self.assertEqual(present["sampled_prices"], ["50"] * 4)
                    self.assertTrue(missing["missing_observations"])
                    self.assertIsNone(missing["sampled_prices"])
                else:
                    self.assertFalse(coverage)

    def test_pre_phase_saved_audit_still_verifies(self):
        _, plan = live.settings(REQUEST, instant("08:59:58"))
        plan.pop("candle_source")
        plan.pop("diagnostics")
        checkpoint = daily.encode(live.Observations(plan, instant("08:59:58")).state)
        definition = daily.encode(plan)
        digest = daily.fingerprint(live.MODE, definition)
        raw = '{"state":' + checkpoint + ',"events":[]}'
        live.verify_audit(definition, digest, checkpoint, [(1, raw, daily.fingerprint(digest, raw))])


class IntradayStrategySourceTests(unittest.TestCase):
    def auth(self):
        auth = Mock()
        auth.get.return_value = dhan_auth.Credentials("fixture", "fixture_old", None)
        return auth

    def fetch(self, auth, pacer, fetch):
        with patch.object(dhan, "fetch_intraday", side_effect=fetch) as upstream:
            result = dhan_chart.read_intraday(CONTRACT, instant("09:00:00").date(), auth, pacer,
                                              clock=lambda: instant("09:03:01"), require_order=True)
        return result, upstream

    def test_empty_response_falls_back_with_pacing_deduplication_and_ist_filter(self):
        first = prices()[0]
        adjacent = first._replace(timestamp=first.timestamp + dt.timedelta(days=1))
        pacer = Mock()
        batch, upstream = self.fetch(self.auth(), pacer, [payload([]), payload([first, first, adjacent])])
        self.assertEqual(pacer.before_fetch.call_count, 2)
        self.assertEqual([c.kwargs["same_ist_day"] for c in upstream.call_args_list], [True, False])
        self.assertEqual([c.args[0] for c in upstream.call_args_list], [CONTRACT.security_id] * 2)
        self.assertEqual(batch.candles, [first])
        self.assertTrue(batch.date_only)

    def test_rejects_mismatched_partial_unsorted_off_grid_and_conflicting_data_without_fallback(self):
        first, second, _ = prices()
        cases = (payload([], securityId="12345"), payload([], partial=True), payload([second, first]),
                 payload([first._replace(timestamp=instant("09:00:01"))]),
                 payload([first, first._replace(raw_volume=Decimal(2))]))
        for response in cases:
            with self.subTest(response=response), patch.object(dhan, "fetch_intraday", return_value=response) as upstream:
                with self.assertRaises(dhan_chart.ChartError):
                    dhan_chart.read_intraday(CONTRACT, first.timestamp.date(), self.auth(), Mock(), require_order=True)
                upstream.assert_called_once()

    def test_rate_limit_cools_down_shared_chart_and_live_pacer(self):
        pacer = dhan_chart.FetchPacer()
        with patch.object(dhan, "fetch_intraday",
                          side_effect=dhan.DhanRequestError("Provider rate limit", status=429, retry_after=20)) as upstream:
            for _ in range(2):
                with self.assertRaises(dhan_chart.ChartError):
                    dhan_chart.read_intraday(CONTRACT, instant("09:03:01").date(), self.auth(), pacer)
            upstream.assert_called_once()

    def test_token_rotation_retries_once_with_pacing_and_uses_retry_request_time(self):
        auth, pacer = self.auth(), Mock()
        old = auth.get.return_value
        new = dhan_auth.Credentials("fixture", "fixture_new", None)
        auth.get.side_effect = [old, new]
        clock = Mock(side_effect=[instant("09:02:59"), instant("09:03:01")])
        with patch.object(dhan, "fetch_intraday",
                          side_effect=[{"errorCode": "DH-901"}, payload(prices())]) as upstream:
            batch = dhan_chart.read_intraday(CONTRACT, instant("09:03:01").date(), auth, pacer,
                                              clock=clock, require_order=True)
        self.assertEqual([c.args[1] for c in upstream.call_args_list], [old.token, new.token])
        self.assertEqual(pacer.before_fetch.call_count, 2)
        auth.get.assert_called_with(rejected=old)
        auth.verified.assert_called_once_with(new)
        self.assertEqual(batch.requested_at, instant("09:03:01"))

    def test_historical_strategy_starts_through_http_and_exports_its_evidence(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        clock = FakeClock()
        clock.current = instant("09:02:58")
        market = FakeMarket(clock)
        directory = Path(tmp.name)
        auth = dhan_auth.DhanAuth(FAKE_CLIENT, FAKE_TOKEN, directory=directory / "auth")
        http = server(directory / "paper.sqlite", 0, live_feed=market.feed, live_clock=clock, auth=auth)
        self.addCleanup(http.server_close)
        threading.Thread(target=http.serve_forever, daemon=True).start()
        self.addCleanup(http.shutdown)
        base = f"http://127.0.0.1:{http.server_port}"
        def read(contract, session, auth, pacer, **kwargs):
            return dhan_chart.IntradayBatch(prices(), clock.now(), False)

        with patch.object(dhan_chart, "read_intraday", side_effect=read) as provider:
            key = call(base, "start", {**REQUEST, "candle_source": sources.HISTORICAL, "diagnostics": True,
                                       "observation_window": 20})["id"]
            market.tick("09:03:01", 52)
            wait_for(lambda: any(e.get("phase") == "first_visible" for e in call(base, "status", {"id": key})["events"]))
            clock.current = instant("09:03:02.100")
            wait_for(lambda: call(base, "status", {"id": key})["state"]["pending"])
            market.tick("09:03:03", 53)
            call(base, "stop", {"id": key})
            audit = call(base, "export", {"id": key})
        self.assertTrue(audit["verified"])
        self.assertTrue(provider.called)
        self.assertEqual(audit["plan"]["candle_source"], sources.HISTORICAL)
        self.assertEqual(audit["plan"]["history_mode"], "shadow")
        self.assertEqual(audit["plan"]["observation_window"], 20)
        self.assertEqual(audit["plan"]["history_signal_window_seconds"], 5)
        signal, = [event["signal"] for event in audit["events"] if event["kind"] == "shadow_signal"]
        self.assertEqual(signal["signal_close"], "110")
        self.assertIsNone(audit["state"]["position"])
        self.assertIsNone(audit["state"]["pending"])
        self.assertFalse(any(event["kind"] in ("bar_completed", "entry") for event in audit["events"]))

    def test_http_stop_discards_in_flight_history_rejection_without_auth_retry(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        clock = FakeClock()
        clock.current = instant("09:00:01")
        market = FakeMarket(clock)
        directory = Path(tmp.name)
        auth = dhan_auth.DhanAuth(FAKE_CLIENT, FAKE_TOKEN, "0123", "JBSWY3DPEHPK3PXP", directory=directory / "auth")
        http = server(directory / "paper.sqlite", 0, live_feed=market.feed, live_clock=clock, auth=auth)
        self.addCleanup(http.server_close)
        threading.Thread(target=http.serve_forever, daemon=True).start()
        self.addCleanup(http.shutdown)
        base = f"http://127.0.0.1:{http.server_port}"
        in_flight, release, returned = threading.Event(), threading.Event(), threading.Event()
        real_history = dhan_chart.read_intraday

        def upstream(*args, **kwargs):
            in_flight.set()
            self.assertTrue(release.wait(5))
            return {"errorCode": "DH-901"}

        def observe_request(*args, **kwargs):
            try:
                return real_history(*args, **kwargs)
            finally:
                returned.set()

        with (
            patch.object(dhan, "fetch_intraday", side_effect=upstream) as market_data,
            patch.object(dhan_chart, "read_intraday", side_effect=observe_request),
            patch.object(dhan_auth, "auth_request") as issuance,
        ):
            key = call(base, "start", {**REQUEST, "candle_source": sources.HISTORICAL})["id"]
            try:
                self.assertTrue(in_flight.wait(4))
                stopped = call(base, "stop", {"id": key})
            finally:
                release.set()
            self.assertTrue(returned.wait(4))
            saved = call(base, "view", {"id": key})
        market_data.assert_called_once()
        issuance.assert_not_called()
        self.assertEqual(saved, stopped)
        self.assertFalse(auth._path.exists())


if __name__ == "__main__":
    unittest.main()
