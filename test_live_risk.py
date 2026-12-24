import csv
import io
import json
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import unittest
from contextlib import closing, contextmanager
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from app import Store, server
import dhan_chart
import dhan_live_feed as wire
import live_paper as live
import live_risk as risk
import mcx_option_session as dhan
import research_backtest as daily
from test_live_paper import (
    CONTRACT, FAKE_CLIENT, FAKE_TOKEN, REQUEST, ROTATED_TOKEN, FakeClock, FakeMarket, FakeSocket, call, instant, packet,
    wait_for,
)


TICK = dhan_chart.tick_metadata("5.0000")
STOP = {"unit": "points", "value": "0.15"}
TARGET = {"unit": "points", "value": "0.20"}


def risk_request(stop=STOP, target=TARGET, **fields):
    return {**REQUEST, "intrabar_risk": {"stop_loss": stop, "take_profit": target}, **fields}


class PaperRun:
    def __init__(self, directory, transport, request, *, experimental=False, acceptance=None):
        self.store = Store(directory, acceptance=acceptance)
        self.clock = FakeClock()
        self.transport = transport
        self.feed = FakeMarket(self.clock).feed
        self.auth = SimpleNamespace(configured=True)
        self.dashboard = live.Dashboard(self.store, self.feed, self.clock, auth=self.auth, experimental=experimental)
        with patch.object(self.dashboard, "run"), patch.object(dhan_chart, "verified_tick_metadata", return_value=TICK):
            self.key = self.dashboard.start({**request, "transport": transport})["id"]
            self.dashboard.worker.join()
        if transport == wire.WEBSOCKET:
            self.dashboard.transition(lambda engine, now: engine.connected(now))

    @property
    def state(self):
        return self.dashboard.engine.state

    def frame(self, at, trades):
        received = instant(at)
        self.clock.current = received
        raw = b"".join(packet(trade_at, price) for trade_at, price in trades)
        packets = wire.decode_message(raw, CONTRACT)
        self.dashboard.transition(lambda engine, now: engine.receive_packets(packets, received, None))

    def tick(self, at, price, *, received=None, requested="08:59:58"):
        received = received or at
        if self.transport == wire.WEBSOCKET:
            self.frame(received, [(at, price)])
        else:
            self.clock.current = instant(received)
            tick = wire.Tick(CONTRACT.security_id, wire.MCX, instant(at), Decimal(str(price)))
            self.dashboard.transition(lambda engine, now: engine.quote(
                tick, "0.05", now, requested_at=instant(requested)))

    def advance(self, at):
        self.clock.current = instant(at)
        self.dashboard.transition(lambda engine, now: engine.check(now))

    def warm(self):
        for minute, price in enumerate((4, 0.8, 0.9, 1.1, 1.25)):
            for second in ((1,) if minute == 4 else (1, 16, 31, 46)):
                self.tick(f"09:{minute:02}:{second:02}", price)
        assert self.state["pending"], self.state

    def buy(self):
        self.warm()
        self.tick("09:04:02", 1.3)
        assert self.state["position"], self.state

    def export(self):
        return self.dashboard.view(self.key, export=True)

    def journal(self):
        with closing(self.store.db()) as db:
            definition, digest, checkpoint = db.execute(
                "select plan,plan_hash,checkpoint from research_live_paper_runs").fetchone()
            records = db.execute("select seq,record,digest from research_live_paper_audit order by seq").fetchall()
        return definition, digest, checkpoint, records

    def disconnect(self, at):
        self.clock.current = instant(at)
        self.dashboard.transition(lambda engine, now: self.dashboard.change(
            engine, now, "Reconnecting", "Test transport disconnected."))


class TickMetadataTests(unittest.TestCase):
    def master(self, rows, with_tick=True):
        fields = sorted(dhan.MASTER_COLUMNS | ({"TICK_SIZE"} if with_tick else set()))
        dest = io.StringIO()
        writer = csv.DictWriter(dest, fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key, "") for key in fields})
        return dest.getvalue().encode()

    def option(self, **fields):
        return {"EXCH_ID": "MCX", "SEGMENT": "M", "SECURITY_ID": CONTRACT.security_id, "INSTRUMENT": dhan.INSTRUMENT,
                "UNDERLYING_SYMBOL": dhan.SYMBOL, "SYMBOL_NAME": dhan.SYMBOL, "SM_EXPIRY_DATE": CONTRACT.expiry,
                "STRIKE_PRICE": CONTRACT.strike, "OPTION_TYPE": CONTRACT.side, "TICK_SIZE": "5.0000", **fields}

    def test_exact_active_master_row_supplies_tick_in_paise(self):
        with patch.object(dhan, "read_dhan", return_value=self.master([self.option(), self.option(EXCH_ID="NSE")])):
            self.assertEqual(dhan_chart.verified_tick_metadata(CONTRACT, instant("08:59:59").date()), TICK)

    def test_missing_conflicting_and_invalid_ticks_fail_closed(self):
        exact = self.option()
        inputs = (self.master([exact], False), self.master([exact, self.option(TICK_SIZE="10")]),
                  self.master([exact, self.option(SECURITY_ID="9631")]), self.master([self.option(STRIKE_PRICE="360")]),
                  self.master([self.option(SM_EXPIRY_DATE="2026-12-13")]))
        inputs += tuple(self.master([self.option(TICK_SIZE=value)]) for value in ("", "0", "5.1", "NaN", "Infinity"))
        for payload in inputs:
            with self.subTest(payload=payload), patch.object(dhan, "read_dhan", return_value=payload):
                with self.assertRaises(dhan_chart.ChartError):
                    dhan_chart.verified_tick_metadata(CONTRACT, instant("08:59:59").date())
        # The original catalog does not require the tick-size column.
        with patch.object(dhan, "read_dhan", return_value=self.master([exact], False)):
            self.assertEqual(dhan_chart.active_contracts(instant("08:59:59").date()), [CONTRACT])


class LevelTests(unittest.TestCase):
    def test_default_off_matches_legacy_plan_and_shadow_rejects_enabled_risk(self):
        at = instant("08:59:59")
        with patch.object(dhan_chart, "verified_tick_metadata") as lookup:
            default = live.settings(REQUEST, at)
            self.assertEqual(default, live.settings(risk_request(None, None), at))
            with self.assertRaisesRegex(daily.BacktestError, "shadow only"):
                live.settings(risk_request(candle_source="dhan_historical"), at)
            with self.assertRaises(daily.BacktestError):
                live.settings(risk_request(candle_source="historical_ws_experimental"), at)
            lookup.assert_not_called()

    def test_rejects_malformed_and_misaligned_configs(self):
        for leg in (False, {}, {"unit": "percent", "value": "100"}, {"unit": "points", "value": "0"},
                    {"unit": "points", "value": "0.06"}, {"unit": "percent", "value": "1e0"},
                    {"unit": "points", "value": "NaN"}, {"unit": "points", "value": float("inf")},
                    {"unit": "ticks", "value": "1"}, {"unit": [], "value": "1"}):
            with self.subTest(leg=leg), patch.object(dhan_chart, "verified_tick_metadata", return_value=TICK):
                with self.assertRaises(daily.BacktestError):
                    live.settings(risk_request(leg, None), instant("08:59:59"))

    def test_levels_are_inclusive_and_percentage_rounding_is_directional(self):
        config = risk.freeze(risk.parse_config(risk_request(
            {"unit": "percent", "value": "12"}, {"unit": "percent", "value": "15"})["intrabar_risk"]), TICK)
        levels = risk.position_levels(config, "1.3", "stamp", 1)
        self.assertEqual(levels["stop_loss"], {"price": "1.15", "requested_distance": "0.156", "effective_distance": "0.15"})
        self.assertEqual(levels["take_profit"], {"price": "1.5", "requested_distance": "0.195", "effective_distance": "0.2"})
        self.assertEqual([risk.crossing(levels, price) for price in ("1.1", "1.15", "1.2", "1.45", "1.5", "1.55")],
                         ["stop_loss", "stop_loss", None, None, "take_profit", "take_profit"])
        for stop, target, price in (({"unit": "percent", "value": "5"}, None, "0.45"),
                                    (STOP, None, "0.15"),
                                    (None, {"unit": "points", "value": "999999990"}, "100")):
            config = risk.freeze(risk.parse_config(risk_request(stop, target)["intrabar_risk"]), TICK)
            with self.assertRaisesRegex(daily.BacktestError, "cannot support"):
                risk.position_levels(config, price, "stamp", 1)

    def test_grid_rejects_off_grid_and_ambiguous_float32_values(self):
        config = {"intrabar_risk": {"tick": TICK}}
        observations = [wire.decode_message(packet("09:04:02", value), CONTRACT)[0][1].price
                        for value in (1.3, 1.31, 900000000)]
        self.assertEqual([risk.grid_price(value, config) for value in observations], ["1.3", None, None])
        rest = {**config, "transport": wire.REST_QUOTE}
        self.assertEqual(risk.grid_price(Decimal("1.30"), rest), "1.3")
        self.assertIsNone(risk.grid_price(Decimal("1.30") + Decimal("0.000000001"), rest))


class IntrabarTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.count = 0

    def run_paper(self, transport=wire.WEBSOCKET, request=None):
        self.count += 1
        return PaperRun(Path(self.temp.name) / f"run-{self.count}.sqlite", transport, request or risk_request())

    def test_both_transports_model_exact_touches_and_gaps_at_sampled_grid_price(self):
        for transport in (wire.WEBSOCKET, wire.REST_QUOTE):
            for price, reason, net in ((1.15, "stop_loss", "-0.35"), (1.05, "stop_loss", "-0.45"),
                                       (1.5, "take_profit", "0.00"), (1.7, "take_profit", "0.20")):
                with self.subTest(transport=transport, price=price):
                    run = self.run_paper(transport)
                    run.buy()
                    run.tick("09:04:29", price)  # Independent of the five-second entry window.
                    audit = run.export()
                    trade, = audit["state"]["trades"]
                    self.assertEqual(trade["exit_reason"], reason)
                    self.assertEqual(Decimal(trade["net_per_unit"]), Decimal(net))
                    self.assertEqual(trade["entry"]["normalized_price"], "1.3")
                    self.assertEqual(Decimal(trade["exit"]["normalized_price"]), Decimal(str(price)))
                    self.assertEqual(Decimal(trade["modeled_exit"]), Decimal(str(price)) - Decimal("0.05"))
                    if transport == wire.WEBSOCKET:
                        self.assertNotEqual(trade["entry"]["observed_price"], "1.3")
                    self.assertEqual(audit["state"]["intrabar"]["status"], "closed")

    def test_stop_only_target_only_and_mixed_settings_freeze(self):
        stop_only = self.run_paper(request=risk_request(STOP, None))
        stop_only.buy()
        stop_only.tick("09:04:03", 1.7)
        self.assertTrue(stop_only.state["active"])
        stop_only.tick("09:04:04", 1.15)
        self.assertEqual(stop_only.export()["state"]["trades"][0]["exit_reason"], "stop_loss")
        target_only = self.run_paper(request=risk_request(None, TARGET))
        target_only.buy()
        target_only.tick("09:04:03", 1.05)
        self.assertTrue(target_only.state["active"])
        target_only.tick("09:04:04", 1.5)
        self.assertEqual(target_only.export()["state"]["trades"][0]["exit_reason"], "take_profit")

        params = risk_request({"unit": "percent", "value": "12"}, TARGET)
        mixed = self.run_paper(request=params)
        params["intrabar_risk"]["stop_loss"]["value"] = "30"
        mixed.buy()
        levels = mixed.state["position"]["intrabar"]
        self.assertEqual((levels["stop_loss"]["price"], levels["take_profit"]["price"]), ("1.15", "1.5"))
        mixed.dashboard.stop(mixed.key)
        self.assertEqual(mixed.export()["plan"]["intrabar_risk"]["stop_loss"]["value"], "12")

    def test_invalid_entry_is_cancelled_and_no_unprotected_buy_is_created(self):
        for raw in (1.3, 1.31):
            run = self.run_paper(request=risk_request({"unit": "percent", "value": "1"}, None))
            run.warm()
            run.tick("09:04:02", raw)
            run.tick("09:04:03", 1.6)
            self.assertIsNone(run.state["position"])
            run.dashboard.stop(run.key)
            audit = run.export()
            self.assertIn("entry_cancelled", {event["kind"] for event in audit["events"]})
            self.assertNotIn("entry", {event["kind"] for event in audit["events"]})

    def test_entry_frame_duplicate_reverse_and_conflicting_timestamps_cannot_close(self):
        run = self.run_paper()
        run.warm()
        run.frame("09:04:03", [("09:04:02", 1.3), ("09:04:03", 1.05)])
        self.assertIsNotNone(run.state["position"])
        run.tick("09:04:03", 1.05, received="09:04:04")
        run.tick("09:04:03", 1.65, received="09:04:05")
        run.tick("09:04:02", 1.05, received="09:04:06")
        self.assertEqual(run.state["trades"], [])
        run.frame("09:04:09", [("09:04:08", 1.55), ("09:04:09", 1.0)])
        self.assertEqual(run.export()["state"]["trades"][0]["exit_reason"], "take_profit")

    def test_unmodelable_crossing_does_not_latch_the_exit(self):
        run = self.run_paper(request=risk_request(slippage_per_fill="1.10"))
        run.buy()
        run.tick("09:04:03", 1.05)
        run.tick("09:04:04", 1.25)
        self.assertTrue(run.state["active"])
        self.assertEqual(run.state["trades"], [])
        run.tick("09:04:05", 1.15)
        audit = run.export()
        reject, = [event for event in audit["events"] if event["kind"] == "risk_rejected"]
        self.assertEqual((reject["rejection"], reject["observation"]["normalized_price"]), ("unmodelable_price", "1.05"))
        self.assertEqual(audit["state"]["trades"][0]["modeled_exit"], "0.05")

    def test_loss_gate_applies_at_entry_and_after_risk_exit(self):
        blocked = self.run_paper(request=risk_request(loss_limit="0.20"))
        blocked.warm()
        blocked.tick("09:04:02", 1.3)
        self.assertIsNone(blocked.state["position"])
        blocked.dashboard.stop(blocked.key)
        self.assertEqual(blocked.export()["state"]["risk_trigger"]["phase"], "entry_costs")
        realized = self.run_paper(request=risk_request(loss_limit="0.30"))
        realized.buy()
        realized.tick("09:04:29", 1.05)
        self.assertEqual(realized.export()["state"]["risk_trigger"]["phase"], "realized")

    def test_cutoff_priority_and_original_inclusive_deadline(self):
        for when in ("09:06:00", "09:06:05", "09:06:05.000001"):
            with self.subTest(when=when):
                run = self.run_paper()
                run.buy()
                run.tick("09:05:01", 1.3)
                run.tick("09:06:00", 1.05, received=when)
                audit = run.export()
                if when == "09:06:05.000001":
                    self.assertEqual(audit["state"]["intrabar"]["status"], "unresolved")
                    self.assertEqual(audit["state"]["trades"], [])
                else:
                    trade, = audit["state"]["trades"]
                    self.assertEqual(trade["exit_reason"], "cutoff")
                    self.assertEqual(trade["exit"]["normalized_price"], "1.05")

    def test_cutoff_after_continuity_loss_keeps_position_even_if_stop_is_crossed(self):
        run = self.run_paper()
        run.buy()
        run.tick("09:05:50", 1.3)
        run.tick("09:06:01", 1.05)
        audit = run.export()
        self.assertEqual(audit["state"]["intrabar"]["status"], "unresolved")
        self.assertEqual(audit["state"]["trades"], [])
        self.assertIsNotNone(audit["state"]["position"])

    def test_cutoff_fence_rolls_back_pre_cutoff_proposal_and_keeps_original_cutoff(self):
        run = self.run_paper()
        run.buy()
        run.tick("09:05:01", 1.3)
        original = live.append

        def slow_append(db, key, digest, state, events):
            original(db, key, digest, state, events)
            if any(event["kind"] == "exit" for event in events):
                run.clock.current = instant("09:06:00")

        with patch.object(live, "append", slow_append):
            run.tick("09:05:59", 1.05)
        self.assertTrue(run.state["active"])
        self.assertIsNotNone(run.state["position"])
        self.assertEqual(run.state["intrabar"]["cutoff_observed_at"], instant("09:06:00").isoformat())
        run.tick("09:06:02", 1.0)
        audit = run.export()
        rejects = [event["rejection"] for event in audit["events"] if event["kind"] == "risk_rejected"]
        self.assertEqual(rejects, ["cutoff_before_commit"])
        self.assertEqual([trade["exit_reason"] for trade in audit["state"]["trades"]], ["cutoff"])

    def test_final_admission_is_persisted_and_delayed_commit_does_not_reverse_exit(self):
        run = self.run_paper()
        run.buy()
        original = live.append

        def delayed_preparation(db, key, digest, state, events):
            original(db, key, digest, state, events)
            if any(event["kind"] == "exit" for event in events):
                run.clock.current = instant("09:05:59.800")

        class DelayedCommit(sqlite3.Connection):
            def commit(self):
                run.clock.current = instant("09:06:00.100")
                super().commit()

        def connection():
            return sqlite3.connect(run.store.path, factory=DelayedCommit)

        with patch.object(live, "append", delayed_preparation), patch.object(run.store, "db", side_effect=connection):
            run.tick("09:05:59", 1.05)
        audit = run.export()
        exited, = [event for event in audit["events"] if event["kind"] == "exit"]
        completed, = [event for event in audit["events"] if event["kind"] == "risk_commit_completion"]
        self.assertEqual(exited["decision_at"], instant("09:05:59").isoformat())
        self.assertEqual(exited["admitted_at"], instant("09:05:59.800").isoformat())
        self.assertEqual(completed["admitted_at"], exited["admitted_at"])
        self.assertEqual(completed["at"], instant("09:06:00.100").isoformat())
        self.assertEqual(audit["state"]["intrabar"]["status"], "closed")
        self.assertEqual(len(audit["state"]["trades"]), 1)

    def test_completion_evidence_failure_does_not_undo_the_committed_exit(self):
        run = self.run_paper()
        run.buy()
        original = live.append

        def fail_diagnostic(db, key, digest, state, events):
            if any(event["kind"] == "risk_commit_completion" for event in events):
                raise sqlite3.OperationalError("diagnostic fixture failure")
            original(db, key, digest, state, events)

        with patch.object(live, "append", fail_diagnostic):
            run.tick("09:04:03", 1.05)
        audit = run.export()
        self.assertEqual(audit["state"]["intrabar"]["status"], "closed")
        self.assertEqual(len(audit["state"]["trades"]), 1)
        self.assertNotIn("risk_commit_completion", [event["kind"] for event in audit["events"]])

    def test_later_frame_clock_latches_cutoff_before_rollback_at_admission(self):
        run = self.run_paper()
        run.buy()
        with patch.object(run.dashboard.engine, "decision_clock", side_effect=[
                instant("09:05:59.200"), instant("09:06:00.001")]), patch.object(
                    run.clock, "now", side_effect=[instant("09:05:59"), instant("09:05:59.500")]):
            run.frame("09:05:59", [("09:05:58", 1.05), ("09:05:59", 1.25)])
        audit = run.export()
        self.assertEqual(audit["state"]["feed"], "Clock unavailable")
        self.assertEqual(audit["state"]["intrabar"]["cutoff_observed_at"], instant("09:06:00.001").isoformat())
        self.assertEqual(audit["state"]["intrabar"]["status"], "unresolved")
        self.assertIsNotNone(audit["state"]["position"])
        self.assertEqual(audit["state"]["trades"], [])

    def test_a_clock_rollback_after_cutoff_admission_rejection_cannot_reopen_it(self):
        run = self.run_paper()
        run.buy()
        original = live.append

        def delayed(db, key, digest, state, events):
            original(db, key, digest, state, events)
            if any(event["kind"] == "exit" for event in events):
                run.clock.current = instant("09:06:00")

        with patch.object(live, "append", delayed):
            run.tick("09:05:59", 1.05)
        run.tick("09:05:59", 1.05, received="09:05:59.500")
        audit = run.export()
        self.assertEqual(audit["state"]["intrabar"]["cutoff_observed_at"], instant("09:06:00").isoformat())
        self.assertEqual(audit["state"]["intrabar"]["status"], "unresolved")
        self.assertEqual(audit["state"]["trades"], [])

    def test_risk_entry_deadline_is_inclusive_by_receipt_on_both_transports(self):
        for transport in (wire.WEBSOCKET, wire.REST_QUOTE):
            for timely in (True, False):
                with self.subTest(transport=transport, timely=timely):
                    run = self.run_paper(transport)
                    run.warm()
                    with patch.object(run.dashboard.engine, "decision_clock", return_value=instant("09:04:05.000001")):
                        run.tick("09:04:05", 1.3, received="09:04:05" if timely else "09:04:05.000001")
                    run.dashboard.stop(run.key)
                    audit = run.export()
                    self.assertEqual(bool(audit["state"]["position"]), timely)

    def test_rest_receipt_before_its_request_fails_closed_even_if_processing_clock_has_recovered(self):
        run = self.run_paper(wire.REST_QUOTE)
        run.buy()
        run.tick("09:04:03", 1.05, requested="09:04:04")
        audit = run.export()
        self.assertEqual(audit["state"]["feed"], "Clock unavailable")
        self.assertEqual(audit["state"]["intrabar"]["status"], "unresolved")
        self.assertEqual(audit["state"]["trades"], [])

    def test_clock_failure_later_in_frame_cancels_an_uncommitted_crossing(self):
        run = self.run_paper()
        run.buy()
        with patch.object(run.dashboard.engine, "decision_clock", side_effect=[
                instant("09:04:04"), instant("09:04:03.999999")]):
            run.frame("09:04:04", [("09:04:03", 1.05), ("09:04:04", 1.25)])
        audit = run.export()
        self.assertEqual(audit["state"]["intrabar"]["status"], "unresolved")
        self.assertEqual(audit["state"]["trades"], [])
        self.assertIn("terminal_before_commit", [event.get("rejection") for event in audit["events"]])

    def test_a_busy_sqlite_commit_cannot_leave_a_speculative_exit_in_the_ledger(self):
        run = self.run_paper()
        run.buy()
        with closing(run.store.db()) as reader:
            reader.execute("begin")
            reader.execute("select count(*) from research_live_paper_audit").fetchone()
            with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                run.tick("09:04:03", 1.05)
        self.assertEqual(run.state["intrabar"]["status"], "unresolved")
        run.dashboard = live.Dashboard(run.store, run.feed, run.clock, auth=run.auth)
        self.assertEqual(run.export()["state"]["trades"], [])

    def test_stale_gap_and_recovery_use_only_a_new_trade(self):
        run = self.run_paper(request=risk_request(max_age=20))
        run.buy()
        run.tick("09:04:05", 1.05, received="09:04:28")
        self.assertEqual(run.state["intrabar"]["status"], "suspended")
        run.tick("09:04:29", 1.3)
        self.assertEqual(run.state["intrabar"]["status"], "monitoring")
        run.advance("09:04:57")
        run.tick("09:04:58", 1.05)
        self.assertEqual(run.export()["state"]["trades"][0]["exit"]["normalized_price"], "1.05")

    def test_future_cross_minute_and_unpriced_receipts_do_not_close(self):
        run = self.run_paper(wire.REST_QUOTE)
        run.buy()
        run.tick("09:04:08", 1.05, received="09:04:07")
        run.tick("09:04:59", 1.05, received="09:05:01")
        run.clock.current = instant("09:05:02")
        run.dashboard.transition(lambda engine, now: engine.quote(None, "0.05", now))
        self.assertEqual(run.state["last_trade"]["trade_at"], instant("09:04:02").isoformat())
        self.assertEqual(run.state["trades"], [])
        run.tick("09:05:03", 1.05)
        self.assertEqual(run.export()["state"]["trades"][0]["exit_reason"], "stop_loss")

    def test_cutoff_off_grid_or_unmodelable_price_is_unresolved_and_zero_is_valid(self):
        for price, expected in ((1.04, "off_grid"), (1.05, "unmodelable_price"), (1.1, None)):
            with self.subTest(price=price):
                run = self.run_paper(wire.REST_QUOTE, request=risk_request(slippage_per_fill="1.10"))
                run.buy()
                run.tick("09:05:01", 1.3)
                run.tick("09:06:01", price)
                audit = run.export()
                if expected:
                    rejected, = [event for event in audit["events"] if event["kind"] == "risk_rejected"]
                    self.assertEqual(rejected["rejection"], expected)
                    self.assertEqual(audit["state"]["intrabar"]["status"], "unresolved")
                else:
                    trade, = audit["state"]["trades"]
                    self.assertEqual((trade["exit_reason"], Decimal(trade["modeled_exit"])), ("cutoff", Decimal(0)))

    def test_reconnect_preserves_position_and_filters_old_connection_trades(self):
        for transport in (wire.WEBSOCKET, wire.REST_QUOTE):
            with self.subTest(transport=transport):
                run = self.run_paper(transport)
                run.buy()
                run.disconnect("09:04:10")
                self.assertEqual(run.state["intrabar"]["status"], "suspended")
                if transport == wire.WEBSOCKET:
                    run.clock.current = instant("09:04:15")
                    run.dashboard.transition(lambda engine, now: engine.connected(now))
                run.tick("09:04:12", 1.05, received="09:04:16", requested="09:04:15")
                self.assertEqual(run.state["trades"], [])
                run.tick("09:04:17", 1.05)
                trade, = run.export()["state"]["trades"]
                self.assertEqual((trade["exit"]["generation"], trade["exit"]["normalized_price"]), (2, "1.05"))

    def test_socket_token_rotation_protects_open_position_in_new_generation(self):
        clock = FakeClock()
        market = FakeMarket(clock)
        tokens = []
        credentials = [SimpleNamespace(client_id=FAKE_CLIENT, token=FAKE_TOKEN)]

        @contextmanager
        def connect(_, token):
            tokens.append(token)
            ws = FakeSocket(market)
            try:
                yield ws
            finally:
                ws.ack()

        auth = SimpleNamespace(configured=True, get=lambda **_: credentials[0],
                               refresh_due=lambda current: current != credentials[0], verified=lambda _: None)
        feed = wire.Feed(connect, lookup=lambda _: self.fail("The risk plan already verified the exact instrument."),
                         available=lambda: True)
        store = Store(Path(self.temp.name) / "rotation.sqlite")
        dashboard = live.Dashboard(store, feed, clock, auth=auth)
        self.addCleanup(dashboard.shutdown)
        with patch.object(dhan_chart, "verified_tick_metadata", return_value=TICK):
            key = dashboard.start(risk_request())["id"]
        wait_for(lambda: dashboard.view(key, verify=False)["state"]["connected"])
        for minute, price in enumerate((4, 0.8, 0.9, 1.1, 1.25)):
            market.tick(f"09:{minute:02}:01", price)
        market.tick("09:04:02", 1.3)
        self.assertIsNotNone(dashboard.view(key, verify=False)["state"]["position"])
        clock.current = instant("09:04:12")
        credentials[0] = SimpleNamespace(client_id=FAKE_CLIENT, token=ROTATED_TOKEN)
        wait_for(lambda: dashboard.view(key, verify=False)["state"]["intrabar"]["generation"] == 2)
        market.tick("09:04:11", 1.05, received="09:04:13")
        self.assertEqual(dashboard.view(key, verify=False)["state"]["trades"], [])
        market.tick("09:04:14", 1.05)
        audit = dashboard.view(key, export=True)
        trade, = audit["state"]["trades"]
        self.assertEqual((trade["exit"]["generation"], trade["exit_reason"]), (2, "stop_loss"))
        self.assertEqual(tokens, [FAKE_TOKEN, ROTATED_TOKEN])
        self.assertNotIn(ROTATED_TOKEN, json.dumps(audit))

    def test_no_exit_data_stop_restart_clock_failure_and_storage_preserve_unresolved(self):
        for failure in ("silence", "stop", "restart", "clock", "storage"):
            with self.subTest(failure=failure):
                run = self.run_paper()
                run.buy()
                committed = json.loads(json.dumps(run.state["position"]))
                if failure == "silence":
                    run.advance("09:06:06")
                elif failure == "stop":
                    run.dashboard.stop(run.key)
                    run.tick("09:04:03", 1.05)
                elif failure == "clock":
                    run.advance("09:04:01")
                elif failure == "storage":
                    with patch.object(live, "append", side_effect=sqlite3.OperationalError("fixture failure")):
                        with self.assertRaises(sqlite3.OperationalError):
                            run.tick("09:04:03", 1.05)
                    self.assertEqual(run.state["intrabar"]["status"], "unresolved")
                    self.assertFalse(run.state["active"])
                if failure in ("restart", "storage"):
                    old = run.dashboard
                    run.dashboard = live.Dashboard(run.store, run.feed, run.clock, auth=run.auth)
                    if failure == "restart":
                        old.transition(lambda engine, now: engine.check(now))
                audit = run.export()
                self.assertEqual(audit["state"]["position"], committed)
                self.assertEqual(audit["state"]["intrabar"]["status"], "unresolved")
                self.assertTrue(audit["state"]["intrabar"]["unresolved_reason"])
                self.assertEqual(audit["state"]["trades"], [])

    def test_risk_audit_rejects_semantic_forgery_with_recomputed_hash_chain(self):
        run = self.run_paper()
        run.buy()
        run.tick("09:04:09", 1.05)
        definition, digest, checkpoint, records = run.journal()
        mutations = (("risk_observation", "observation", "normalized_price", "1"),
                     ("risk_observation", "observation", "generation", 99),
                     ("exit", "trade", "exit_reason", "take_profit"),
                     ("exit", None, "admitted_at", instant("09:06:00").isoformat()),
                     ("entry", "position", "modeled_entry", "1.30"))
        for kind, nested, field, value in mutations:
            changed, previous = [], digest
            for seq, raw, _ in records:
                snapshot = json.loads(raw)
                for event in snapshot["events"]:
                    if event["kind"] == kind:
                        target = event[nested] if nested else event
                        target[field] = value
                raw = daily.encode(snapshot)
                previous = daily.fingerprint(previous, raw)
                changed.append((seq, raw, previous))
            with self.subTest(kind=kind, field=field), self.assertRaises(daily.BacktestError) as rejected:
                live.verify_audit(definition, digest, checkpoint, changed)
            self.assertEqual(rejected.exception.status, 409)

    def test_versioned_audit_rejects_a_rehashed_continuation_after_terminal_stop(self):
        run = self.run_paper()
        run.buy()
        run.dashboard.stop(run.key)
        definition, digest, checkpoint, records = run.journal()
        state = json.loads(checkpoint)
        boundary = instant("09:04:03").isoformat()
        state.update(active=True, connected=True, clock=boundary, feed="Reconnected")
        state["intrabar"].update(generation=2, ready_after=boundary, status="recovering", unresolved_reason=None)
        frame = daily.encode({"state": state, "events": [
            {"kind": "risk_feed", "at": boundary, "generation": 2, "ready_after": boundary}]})
        records.append((records[-1][0] + 1, frame, daily.fingerprint(records[-1][2], frame)))
        with self.assertRaises(daily.BacktestError):
            live.verify_audit(definition, digest, daily.encode(state), records)

    def assert_rehashed_audit_rejected(self, definition, digest, prefix, *frames):
        records = prefix.copy()
        for frame in frames:
            seq, _, previous = records[-1]
            raw = daily.encode(frame)
            records.append((seq + 1, raw, daily.fingerprint(previous, raw)))
        with self.assertRaises(daily.BacktestError) as rejected:
            live.verify_audit(definition, digest, daily.encode(frames[-1]["state"]), records)
        self.assertEqual(rejected.exception.status, 409)

    def test_audit_rejects_contradictory_stop_flags_even_before_a_continuation(self):
        run = self.run_paper()
        run.buy()
        run.dashboard.stop(run.key)
        definition, digest, checkpoint, records = run.journal()
        live.verify_audit(definition, digest, checkpoint, records)
        for mismatch in ("terminal flag", "downgraded feed", "disconnection flag", "connected checkpoint", "pending"):
            with self.subTest(mismatch=mismatch):
                stopped = json.loads(records[-1][1])
                event, = [event for event in stopped["events"] if event["kind"] == "feed"]
                state = stopped["state"]
                if mismatch in {"terminal flag", "downgraded feed"}:
                    event["risk_terminal"] = False
                    state["active"] = True
                    state["intrabar"].update(status="suspended", unresolved_reason=None)
                    if mismatch == "downgraded feed":
                        state["feed"] = "Reconnecting"
                elif mismatch == "disconnection flag":
                    event["risk_disconnected"] = False
                elif mismatch == "connected checkpoint":
                    state["connected"] = True
                else:
                    state["pending"] = {"signal": state["position"]["signal"]}
                self.assert_rehashed_audit_rejected(definition, digest, records[:-1], stopped)

    def test_audit_rejects_causal_entry_and_exit_records_after_stop(self):
        for fill in ("entry", "exit"):
            with self.subTest(fill=fill):
                stopped, control = self.run_paper(), self.run_paper()
                for run in (stopped, control):
                    if fill == "entry":
                        run.warm()
                    else:
                        run.buy()
                stopped.dashboard.stop(stopped.key)
                if fill == "entry":
                    control.tick("09:04:02", 1.3)
                else:
                    control.tick("09:04:03", 1.05)
                definition, digest, checkpoint, records = stopped.journal()
                live.verify_audit(definition, digest, checkpoint, records)
                control_definition, control_digest, control_checkpoint, control_records = control.journal()
                live.verify_audit(control_definition, control_digest, control_checkpoint, control_records)
                control_frames = (json.loads(raw) for _, raw, _ in control_records)
                filled = next(frame for frame in control_frames
                              if any(event["kind"] == fill for event in frame["events"]))
                self.assert_rehashed_audit_rejected(definition, digest, records, filled)
                terminal = json.loads(records[-1][1])
                filled["events"] = terminal["events"] + filled["events"]
                self.assert_rehashed_audit_rejected(definition, digest, records[:-1], filled)

    def test_audit_rejects_commit_return_with_mutation_or_repetition(self):
        run = self.run_paper()
        run.buy()
        run.tick("09:04:03", 1.05)
        definition, digest, checkpoint, records = run.journal()
        live.verify_audit(definition, digest, checkpoint, records)
        completion = json.loads(records[-1][1])
        self.assertEqual(completion["events"][0]["kind"], "risk_commit_completion")
        self.assert_rehashed_audit_rejected(definition, digest, records, completion)
        closed = json.loads(records[-2][1])
        closed["state"]["connected"] = True
        self.assert_rehashed_audit_rejected(definition, digest, records[:-2], closed)
        completion["state"]["position"] = json.loads(records[-3][1])["state"]["position"]
        self.assertIsNotNone(completion["state"]["position"])
        self.assert_rehashed_audit_rejected(definition, digest, records[:-1], completion)

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_ui_configures_both_legs_and_exports_versioned_risk_audit(self):
        clock = FakeClock()
        market = FakeMarket(clock)
        auth = SimpleNamespace(configured=True, status=lambda: {"state": "configured", "client_id": "********"},
                               get=lambda **_: SimpleNamespace(client_id=FAKE_CLIENT, token=FAKE_TOKEN),
                               refresh_due=lambda _: False)
        with server(Path(self.temp.name) / "ui.sqlite", 0, live_feed=market.feed, live_clock=clock, auth=auth) as http:
            host = f"http://127.0.0.1:{http.server_port}"
            worker = threading.Thread(target=http.serve_forever, daemon=True)
            worker.start()
            try:
                with patch.object(dhan_chart, "verified_tick_metadata", return_value=TICK):
                    result = subprocess.run(["node", str(Path(__file__).with_name("test_ui_smoke.cjs")), host,
                                             "--live-risk"], capture_output=True, text=True, timeout=20)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                exported = call(host, "export", {"id": 1})
                self.assertTrue(exported["verified"])
                self.assertEqual(exported["plan"]["intrabar_risk"]["version"], risk.VERSION)
            finally:
                http.shutdown()
                worker.join()
