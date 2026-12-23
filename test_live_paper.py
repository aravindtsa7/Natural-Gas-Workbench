import datetime as dt
import io
import json
import queue
import shutil
import socket
import sqlite3
import struct
import subprocess
import tempfile
import threading
import time
import unittest
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from decimal import Decimal
from email.message import Message
from http import HTTPStatus
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit
from urllib.request import ProxyHandler, Request, build_opener

from app import Store, server
import dhan_auth
import dhan_chart
import dhan_live_feed as wire
import live_paper as live
from mcx_option_session import IST
from test_dhan_auth import jwt


CONTRACT = dhan_chart.Contract("586795", "2026-12-23", "375", "CE")
FAKE_CLIENT = "fixture-client-sentinel"
FAKE_TOKEN = "fixture-token-sentinel.XYZ"
ROTATED_TOKEN = "fixture-rotated-token-sentinel"
DAY = "2026-12-14"
REQUEST = {**CONTRACT._asdict(), "strategy": {"id": "close-breakout-v1", "parameters": {"lookback": 2}},
           "start": "09:00", "end": "09:08", "cutoff": "09:06", "round_trip_fee": "0.10", "slippage_per_fill": "0.05",
           "loss_limit": "20", "max_age": 90, "observation_window": 5, "confirmed": True}
HTTP = build_opener(ProxyHandler({}))

# AWS market-data captures on 2026-12-17 IST. Repacked from validated ticker fields and byte-checked.
CAPTURED_TICKER_PAIR = bytes.fromhex(
    "021000052bf40800cdcc0c4140ca236b 021000052bf4080000000c411aca236b")  # 17:10:49
CAPTURED_TICKER_TRIPLE = bytes.fromhex(
    "021000052bf40800cdcc10414dca236b 021000052bf40800cdcc10414dca236b "
    "021000052bf40800cdcc10414dca236b")  # 17:11:01


def instant(value):
    return dt.datetime.fromisoformat(f"{DAY}T{value}+05:30")


def packet(at, price, *, key=586795, segment=5):
    return struct.pack("<BHBIfI", 2, 16, segment, key, price, int(instant(at).timestamp()))


def disconnect_packet(reason):
    return struct.pack("<BHBIH", 50, 10, 0, 0, reason)


class FakeClock:
    def __init__(self):
        self.current = instant("08:59:58")
        self.waits = []

    def now(self):
        return self.current

    def monotonic(self):
        return time.monotonic()

    def wait(self, stopped, seconds):
        self.waits.append(seconds)
        return stopped.wait(.01)


class QuoteClock(FakeClock):
    def __init__(self):
        super().__init__()
        self.elapsed = 0.0
        self.pause_at = None

    def monotonic(self):
        return self.elapsed

    def wait(self, stopped, seconds):
        if not stopped.wait(.002) and (self.pause_at is None or self.elapsed < self.pause_at):
            self.elapsed += seconds
        return stopped.is_set()


class FakeSocket:
    def __init__(self, fixture):
        self.fixture = fixture
        self.done = None
        self.latency = .003

    def send(self, message):
        subscription = json.loads(message)
        assert subscription == wire.subscription(CONTRACT)  # No other route, request code or instrument allowed.
        self.fixture.requests.append(subscription)

    def recv(self, timeout):
        self.ack()
        try:
            raw, self.done = self.fixture.frames.get(timeout=timeout)
        except queue.Empty:
            raise TimeoutError from None
        if isinstance(raw, Exception):
            raise raw
        return raw

    def ack(self):
        if self.done:
            self.done.set()
            self.done = None


class FakeMarket:
    def __init__(self, clock):
        self.clock = clock
        self.frames = queue.Queue()
        self.requests = []
        self.feed = wire.Feed(self.connect, lambda day: [CONTRACT] if day.isoformat() <= CONTRACT.expiry else [], lambda: True)

    @contextmanager
    def connect(self, client_id, token):
        assert client_id == FAKE_CLIENT and token == FAKE_TOKEN
        transport = FakeSocket(self)
        try:
            yield transport
        finally:
            transport.ack()

    def deliver(self, raw, received):
        self.clock.current = instant(received)
        done = threading.Event()
        self.frames.put((raw, done))
        if not done.wait(4):
            raise AssertionError("Fake market frame was not consumed")

    def tick(self, at, price, *, received=None, **kwargs):
        self.deliver(packet(at, price, **kwargs), received or at)


def call(base, action, data=None, status=200, origin=None):
    request = Request(base + "/api/research-live-paper-" + action, data=json.dumps(data or {}).encode() if origin is None else b"",
                      headers={"Origin": base if origin is None else origin, "Content-Type": "application/json"})
    try:
        response = HTTP.open(request, timeout=5)
    except HTTPError as exc:
        response = exc
    with response:
        raw = response.read()
        assert response.status == status, (action, response.status, raw[:200])
        assert response.headers["Cache-Control"] == "no-store"
        assert FAKE_TOKEN.encode() not in raw and FAKE_CLIENT.encode() not in raw
        return json.loads(raw)


def wait_for(condition, timeout=5):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        state = condition()
        if state:
            return state
        time.sleep(.02)
    raise AssertionError("Timed out waiting for paper feed state")


def breakout(market):
    for at, price in (("09:00:01", 200), ("09:01:01", 100), ("09:02:01", 101), ("09:03:01", 105), ("09:04:01", 108)):
        market.tick(at, price)


class ObservedEntryParityTests(unittest.TestCase):
    def warm_observed(self, transport, *, window=5):
        start = instant("08:59:59")
        _, plan = live.settings({**REQUEST, "transport": transport, "observation_window": window}, start)
        engine = live.Observations(plan, start)
        if transport == wire.WEBSOCKET:
            engine.connected(start)

        def receive(received, *trades):
            if transport == wire.WEBSOCKET:
                frame = b"".join(packet(trade_at, price) for trade_at, price in trades)
                return engine.receive_packets(wire.decode_message(frame, CONTRACT), instant(received), None)
            (trade_at, price), = trades
            tick = wire.Tick(CONTRACT.security_id, wire.MCX, instant(trade_at), Decimal(price))
            return engine.quote(tick, "0.25", instant(received))

        for when, price in (("09:00:01", 200), ("09:01:01", 100), ("09:02:01", 101), ("09:03:01", 105)):
            receive(when, (when, price))
        return engine, receive

    def test_websocket_bundled_predecision_trade_cannot_fill(self):
        engine, receive = self.warm_observed(wire.WEBSOCKET)
        events = receive("09:04:03", ("09:04:01", 108), ("09:04:02", 106))
        signal = engine.state["pending"]["signal"]
        self.assertEqual(signal["observed_trigger_trade_at"], instant("09:04:01").isoformat())
        self.assertEqual(signal["decided_at"], instant("09:04:03").isoformat())
        self.assertEqual(engine.state["last_trade"]["trade_at"], instant("09:04:02").isoformat())
        self.assertEqual(engine.state["last_trade"]["observed_at"], signal["decided_at"])
        self.assertNotIn("entry", [event["kind"] for event in events])
        self.assertIsNone(engine.state["position"])

        events = receive("09:04:04", ("09:04:04", 107))
        entry, = [event["position"]["entry"] for event in events if event["kind"] == "entry"]
        self.assertEqual(entry["observed_price"], "107")
        self.assertEqual(entry["trade_at"], instant("09:04:04").isoformat())

    def test_rest_quote_received_after_decision_cannot_fill_on_an_earlier_trade(self):
        engine, receive = self.warm_observed(wire.REST_QUOTE)
        receive("09:04:02.250", ("09:04:01", 108))
        signal = engine.state["pending"]["signal"]
        self.assertEqual(signal["observed_trigger_trade_at"], instant("09:04:01").isoformat())
        self.assertEqual(signal["decided_at"], instant("09:04:02.250").isoformat())
        events = receive("09:04:02.750", ("09:04:02", 106))
        self.assertEqual(engine.state["last_trade"]["trade_at"], instant("09:04:02").isoformat())
        self.assertEqual(engine.state["last_trade"]["observed_at"], instant("09:04:02.750").isoformat())
        self.assertNotIn("entry", [event["kind"] for event in events])
        self.assertIsNone(engine.state["position"])

        events = receive("09:04:04", ("09:04:04", 107))
        entry, = [event["position"]["entry"] for event in events if event["kind"] == "entry"]
        self.assertEqual(entry["observed_price"], "107")
        self.assertEqual(entry["trade_at"], instant("09:04:04").isoformat())

    def test_both_transports_keep_causal_fill_and_configured_observed_window(self):
        for transport in (wire.WEBSOCKET, wire.REST_QUOTE):
            for window, fill_at in ((5, "09:04:02"), (20, "09:04:07")):
                with self.subTest(transport=transport, window=window):
                    engine, receive = self.warm_observed(transport, window=window)
                    receive("09:04:01", ("09:04:01", 108))
                    self.assertEqual(engine.state["pending"]["deadline"], instant(f"09:04:{window:02}").isoformat())
                    events = receive(fill_at, (fill_at, 106))
                    entry, = [event["position"]["entry"] for event in events if event["kind"] == "entry"]
                    self.assertEqual(entry["observed_price"], "106")
                    self.assertEqual(entry["trade_at"], instant(fill_at).isoformat())


class LivePaperTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "live.sqlite"
        self.clock = FakeClock()
        self.market = FakeMarket(self.clock)
        self.auth = dhan_auth.DhanAuth(FAKE_CLIENT, FAKE_TOKEN, directory=self.path.parent / "private")
        self.http = server(self.path, 0, live_feed=self.market.feed, live_clock=self.clock, auth=self.auth)
        self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.thread.join, 3)
        self.addCleanup(self.http.server_close)
        self.addCleanup(self.http.shutdown)
        self.base = f"http://127.0.0.1:{self.http.server_port}"

    @unittest.skipUnless(shutil.which("node"), "Node is needed for the browser-like UI regression")
    def test_live_paper_ui_uses_backend_auth_without_credential_fields(self):
        smoke = Path(__file__).with_name("test_ui_smoke.cjs")
        result = subprocess.run(["node", str(smoke), self.base, "--live-auth"], capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def start(self, **changes):
        subscriptions = len(self.market.requests)
        key = call(self.base, "start", {**REQUEST, **changes})["id"]
        wait_for(lambda: len(self.market.requests) > subscriptions)
        return {"id": key}

    def status(self, key):
        return call(self.base, "status", key)["state"]

    def test_normal_simulation_uses_only_completed_bars_and_distinct_observed_entry_and_cutoff_exit(self):
        logs = io.StringIO()
        with redirect_stderr(logs):
            key = self.start()
            for at, price in (("09:00:01", 200), ("09:01:01", 100), ("09:02:01", 101), ("09:03:01", 105)):
                self.market.tick(at, price)
                self.assertIsNone(self.status(key)["position"])
                self.assertIsNone(self.status(key)["pending"])
            self.market.tick("09:04:01", 108)
            st = self.status(key)
            self.assertIsNone(st["position"])
            self.assertEqual(st["pending"]["signal"]["signal_close"], "105")
            self.assertEqual(st["pending"]["signal"]["breakout_level"], "101")
            self.market.tick("09:04:01", 108)  # Same event is not a second observation.
            self.assertIsNone(self.status(key)["position"])
            self.market.tick("09:04:02", 106, received="09:04:03")
            self.assertEqual(self.status(key)["position"]["entry"]["observed_at"], instant("09:04:03").isoformat())
            self.market.tick("09:05:01", 109)
            self.market.tick("09:06:01", 110)
            run = call(self.base, "view", key)
        self.assertEqual(logs.getvalue(), "")
        self.assertTrue(run["verified"])
        self.assertEqual(run["plan"]["mode"], live.MODE)
        self.assertFalse(run["state"]["active"])
        self.assertIsNone(run["state"]["position"])
        trade, = run["state"]["trades"]
        self.assertEqual(trade["entry"]["trade_at"], instant("09:04:02").isoformat())
        self.assertEqual(trade["exit"]["trade_at"], instant("09:06:01").isoformat())
        self.assertEqual([trade[k] for k in ("gross_per_unit", "round_trip_fee", "total_slippage", "net_per_unit")],
                         ["4", "0.1", "0.10", "3.80"])
        self.assertEqual(self.market.requests, [wire.subscription(CONTRACT)])
        data = self.path.read_bytes()
        self.assertNotIn(FAKE_TOKEN.encode(), data)
        self.assertNotIn(FAKE_CLIENT.encode(), data)

    def test_bundled_fresh_tickers_contribute_to_the_same_completed_bar(self):
        key = self.start()
        self.market.tick("09:00:01", 99)
        self.market.deliver(packet("09:01:01", 100) + packet("09:01:02", 104), "09:01:03")
        self.market.tick("09:01:02", 104, received="09:01:04")
        self.market.tick("09:02:01", 101)
        call(self.base, "stop", key)
        audit = call(self.base, "export", key)
        self.assertTrue(audit["verified"])
        bar, = [event for event in audit["events"] if event["kind"] == "bar_completed"]
        self.assertEqual(bar["observations"], {
            "first": {"trade_at": instant("09:01:01").isoformat(), "received_at": instant("09:01:03").isoformat()},
            "last": {"trade_at": instant("09:01:02").isoformat(), "received_at": instant("09:01:03").isoformat()},
            "count": 2,
        })
        self.assertEqual(audit["state"]["transport"]["packet_types"], {"ticker": 5})

    def test_stale_disconnect_bounded_reconnect_duplicate_and_gap_restart_warmup(self):
        key = self.start(max_age=70, cutoff="09:15", end="09:17")
        breakout(self.market)
        self.assertIsNotNone(self.status(key)["pending"])
        self.market.deliver(OSError(FAKE_TOKEN), "09:04:02")
        wait_for(lambda: len(self.market.requests) == 2)
        self.assertEqual(self.clock.waits, [1])
        self.market.tick("09:04:01", 108, received="09:04:03")  # Reconnect echo cannot fill.
        self.assertIsNone(self.status(key)["pending"])
        self.assertIsNone(self.status(key)["position"])
        self.market.tick("09:04:02", 110, received="09:05:04")  # Prior-minute observation.
        self.assertEqual(self.status(key)["feed"], "Stale data")
        self.market.tick("09:05:06", 109)
        self.market.tick("09:04:30", 108, received="09:05:07")  # Out-of-order packet.
        self.assertEqual(self.status(key)["feed"], "Timestamp rejected")
        self.market.tick("09:05:08", 109)
        self.market.tick("09:07:01", 100)  # Unobserved intervening minute, no recovered signal.
        self.assertIsNone(self.status(key)["pending"])
        self.assertIsNone(self.status(key)["position"])
        for at, price in (("09:08:01", 101), ("09:09:01", 102), ("09:10:01", 105), ("09:11:01", 107)):
            self.market.tick(at, price)
        self.assertIsNotNone(self.status(key)["pending"])
        self.market.tick("09:11:02", 108)
        self.assertIsNotNone(self.status(key)["position"])
        call(self.base, "stop", key)

    def test_watchdog_cancels_pending_and_cutoff_cannot_manufacture_an_exit(self):
        key = self.start()
        breakout(self.market)
        self.clock.current = instant("09:04:06")
        wait_for(lambda: not self.status(key)["pending"])
        self.market.tick("09:04:07", 110)
        self.assertIsNone(self.status(key)["position"])
        call(self.base, "stop", key)
        time.sleep(.3)
        self.clock.current = instant("08:59:58")
        key = self.start()
        breakout(self.market)
        self.market.tick("09:04:02", 108)
        self.clock.current = instant("09:06:06")
        wait_for(lambda: not self.status(key)["active"])
        self.assertIsNotNone(self.status(key)["position"])
        self.assertEqual(self.status(key)["trades"], [])

    def test_loss_gate_and_manual_stop_cancel_pending(self):
        key = self.start(loss_limit="0.20")
        breakout(self.market)
        self.market.tick("09:04:02", 108)
        self.assertEqual(self.status(key)["risk_trigger"]["phase"], "entry_costs")
        self.assertIsNone(self.status(key)["position"])
        call(self.base, "stop", key)
        time.sleep(.3)
        self.clock.current = instant("08:59:58")
        key = self.start()
        breakout(self.market)
        result = call(self.base, "stop", key)
        self.assertFalse(result["state"]["active"])
        self.assertIsNone(result["state"]["pending"])
        self.assertIsNone(result["state"]["position"])
        self.assertIn("entry_cancelled", [e["kind"] for e in result["events"]])

    def test_wrong_contract_expiry_origin_and_provider_entitlement_fail_closed(self):
        call(self.base, "start", REQUEST, 403, origin="http://wrong.invalid")
        call(self.base, "start", {**REQUEST, "confirmed": False}, 400)
        call(self.base, "start", {**REQUEST, "client_id": FAKE_CLIENT, "token": FAKE_TOKEN}, 400)
        call(self.base, "start", {**REQUEST, "expiry": "2026-12-13"}, 400)
        unavailable = {"id": call(self.base, "start", {**REQUEST, "strike": "999"})["id"]}
        wait_for(lambda: self.status(unavailable)["feed"] == "Unavailable")
        self.assertEqual(self.market.requests, [])
        time.sleep(.1)
        key = self.start()
        self.market.deliver(struct.pack("<BHBIH", 50, 10, 0, 0, 806), "09:00:01")
        run = wait_for(lambda: call(self.base, "view", key)
                       if not self.status(key)["active"] else None)
        self.assertIn("entitlement is unavailable", run["events"][-1]["reason"])
        self.assertEqual(self.clock.waits, [])
        time.sleep(.1)
        self.clock.current = instant("08:59:58")
        key = self.start()
        self.market.tick("09:00:01", 100, key=586796)
        self.assertEqual(self.status(key)["feed"], "Unavailable")
        self.assertIsNone(self.status(key)["position"])

    def test_restart_around_committed_fill_and_audit_verification(self):
        key = self.start()
        breakout(self.market)
        self.market.tick("09:04:02", 106)
        run = call(self.base, "view", key)
        self.assertEqual(sum(e["kind"] == "entry" for e in run["events"]), 1)
        restarted = live.Dashboard(Store(self.path), self.market.feed, self.clock, auth=self.auth)
        reopened = restarted.view(key["id"])
        self.assertEqual(reopened["state"]["feed"], "Interrupted")
        self.assertFalse(reopened["state"]["active"])
        self.assertEqual(reopened["state"]["position"], run["state"]["position"])
        self.market.tick("09:05:01", 110)
        reopened = restarted.view(key["id"])
        self.assertEqual(sum(e["kind"] == "entry" for e in reopened["events"]), 1)
        self.assertEqual(restarted.show_state()["active"], None)

    def test_transport_disconnects_use_bounded_backoff_and_never_blindly_restart(self):
        key = self.start()
        for attempt in range(len(live.BACKOFF) + 1):
            self.market.deliver(OSError(FAKE_TOKEN), "09:00:01")
            if attempt < len(live.BACKOFF):
                wait_for(lambda: len(self.market.requests) == attempt + 2)
        run = wait_for(lambda: call(self.base, "view", key) if not self.status(key)["active"] else None)
        self.assertIn("bounded reconnect", run["events"][-1]["reason"])
        self.assertEqual(self.clock.waits, list(live.BACKOFF))
        self.assertEqual(len(self.market.requests), len(live.BACKOFF) + 1)
        audit = call(self.base, "export", key)
        failures = [event for event in audit["events"] if event["kind"] == "transport_failure"]
        self.assertEqual([(event["stage"], event["category"]) for event in failures],
                         [("receive", "network_error")] * (len(live.BACKOFF) + 1))

    def test_wrong_contract_packet_cancels_pending_before_any_fill(self):
        key = self.start()
        breakout(self.market)
        self.assertIsNotNone(self.status(key)["pending"])
        self.market.tick("09:04:02", 108, key=586796)
        state = self.status(key)
        self.assertEqual(state["feed"], "Unavailable")
        self.assertIsNone(state["pending"])
        self.assertIsNone(state["position"])

    def test_no_late_open_or_correction_and_invalid_old_packet_resets_warmup(self):
        key = self.start()
        breakout(self.market)
        self.market.tick("09:04:02", 105, received="09:04:06")
        self.assertIsNone(self.status(key)["position"])
        self.assertIsNone(self.status(key)["pending"])
        self.market.tick("09:03:01", 105, received="09:04:07")  # Identical original observation is idempotent.
        self.assertIsNone(self.status(key)["position"])
        self.market.tick("09:04:02", 110, received="09:04:08")  # Conflicting timestamp, not a new fill.
        self.assertEqual(self.status(key)["feed"], "Timestamp rejected")

    def test_failed_storage_transaction_cannot_publish_or_replay_a_fill(self):
        key = self.start()
        breakout(self.market)
        self.assertIsNotNone(self.status(key)["pending"])
        original = live.append

        def fail_after_write(db, run_id, digest, state, events):
            original(db, run_id, digest, state, events)
            if any(event["kind"] == "entry" for event in events):
                raise sqlite3.OperationalError("Controlled rollback")

        with patch.object(live, "append", fail_after_write):
            self.market.tick("09:04:02", 106)
        self.assertEqual(self.status(key)["feed"], "Storage unavailable")
        self.assertFalse(self.status(key)["active"])
        saved = call(self.base, "view", key)
        self.assertIsNone(saved["state"]["position"])
        self.assertNotIn("entry", [event["kind"] for event in saved["events"]])
        self.assertIsNone(live.Dashboard(Store(self.path), self.market.feed, self.clock, auth=self.auth).view(key["id"])["state"]["pending"])

    def test_controlled_reconnect_and_complete_credential_free_audit(self):
        key = self.start()
        self.assertIn("before exporting", call(self.base, "export", key, status=409)["error"])
        self.market.deliver(struct.pack("<BHBIfI", 6, 16, 5, 586795, 101, 0), "09:00:00")
        breakout(self.market)
        pending = self.status(key)["pending"]
        self.assertIsNotNone(pending)
        call(self.base, "reconnect", key)
        wait_for(lambda: len(self.market.requests) == 2)
        self.market.tick("09:04:01", 108, received="09:04:02")  # Echo from before disconnect.
        self.assertIsNone(self.status(key)["pending"])
        self.assertIsNone(self.status(key)["position"])
        call(self.base, "stop", key)
        audit = call(self.base, "export", key)
        self.assertEqual(audit["plan"]["transport_mode"], "injected-test")
        self.assertRegex(audit["audit_hash"], "^[a-f0-9]{64}$")
        self.assertTrue(audit["verified"])
        counts = audit["state"]["transport"]["packet_types"]
        self.assertEqual(counts, {"ticker": 6, "previous_close": 1})
        self.assertEqual(sum(e["kind"] == "subscription_sent" for e in audit["events"]), 2)
        self.assertEqual(sum(e["kind"] == "matching_ticker" for e in audit["events"]), 2)
        self.assertTrue(any(e["kind"] == "heartbeat_sample" for e in audit["events"]))
        self.assertTrue(any(e["kind"] == "entry_cancelled" for e in audit["events"]))
        completed = [e for e in audit["events"] if e["kind"] == "bar_completed"]
        self.assertEqual(len(completed), 3)
        self.assertEqual(completed[0]["observations"]["first"]["trade_at"], instant("09:01:01").isoformat())
        self.assertEqual(audit["state"]["transport"]["last_ticker"]["received_at"], instant("09:04:02").isoformat())
        self.assertNotIn("entry", [e["kind"] for e in audit["events"]])


class RestQuotePollTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "quote.sqlite"
        self.clock = QuoteClock()
        self.responses = queue.Queue()
        self.requests = []
        self.quote_tokens = []
        # No TLS connection occurs in this fixture. Keep Windows trust-store
        # loading out of the fake-clock polling and timeout assertions.
        self.enterContext(patch.object(wire.rest_quote, "ssl"))
        build = self.enterContext(patch.object(wire.rest_quote, "build_opener"))
        build.return_value.open.side_effect = self.quote_http
        # REST uses the pinned option, even when the optional WebSocket backend is unavailable.
        feed = wire.Feed(available=lambda: False, lookup=lambda _: self.fail("Unexpected instrument master lookup"))
        self.auth_directory = self.path.parent / "private"
        self.auth = dhan_auth.DhanAuth(FAKE_CLIENT, FAKE_TOKEN, "0123", "JBSWY3DPEHPK3PXP", directory=self.auth_directory)
        self.enterContext(patch.object(self.auth, "_issue", side_effect=dhan_auth.AuthError("Mock provider unavailable.")))
        self.http = server(self.path, 0, live_feed=feed, live_clock=self.clock, auth=self.auth)
        thread = threading.Thread(target=self.http.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 3)
        self.addCleanup(self.http.server_close)
        self.addCleanup(self.http.shutdown)
        self.base = f"http://127.0.0.1:{self.http.server_port}"

    def quote_http(self, request, timeout):
        self.assertEqual(request.full_url, "https://api.dhan.co/v2/marketfeed/quote")
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(json.loads(request.data), {"MCX_COMM": [586795]})
        self.assertEqual(request.get_header("Client-id"), FAKE_CLIENT)
        token = request.get_header("Access-token")
        self.assertIn(token, (FAKE_TOKEN, ROTATED_TOKEN))
        self.quote_tokens.append(token)
        self.assertEqual(timeout, 3)
        self.requests.append((self.clock.monotonic(), request.get_method(), urlsplit(request.full_url).path))
        status, body, received, retry_after = self.responses.get_nowait()
        self.clock.elapsed += .375
        self.clock.current = instant(received)
        headers = Message()
        headers["X-Private-Fixture"] = FAKE_TOKEN
        if retry_after is not None:
            headers["Retry-After"] = str(retry_after)
        source = io.BytesIO(json.dumps(body).encode())
        if status != 200:
            raise HTTPError(request.full_url, status, FAKE_CLIENT, headers, source)
        source.code, source.headers = status, headers
        return source

    def deliver(self, traded, price, *, received=None, key="586795"):
        quote = {"last_price": price, "depth": {"buy": [{"price": 100}], "sell": [{"price": 100.25}]}}
        if traded is not None:
            quote["last_trade_time"] = instant(traded).strftime("%d/%m/%Y %H:%M:%S")
        self.responses.put((200, {"status": "success", "data": {"MCX_COMM": {key: quote}}}, received or traded, None))

    def start_quote(self, **changes):
        response = call(self.base, "start", {**REQUEST, "transport": "rest_quote", "max_age": 20, **changes})
        return {"id": response["id"]}

    def terminal(self, key):
        wait_for(lambda: not call(self.base, "status", key)["state"]["active"], timeout=10)
        return call(self.base, "export", key)

    def assert_quote_routes(self, count):
        self.assertEqual(len(self.requests), count)
        self.assertEqual({(method, route) for _, method, route in self.requests}, {("POST", "/v2/marketfeed/quote")})
        for previous, current in zip(self.requests, self.requests[1:]):
            self.assertGreaterEqual(current[0] - previous[0], 1.0)

    def test_normal_quote_poll_uses_observed_bars_fills_and_spread_with_one_second_minimum(self):
        for minute, price in enumerate((200, 100, 101, 105, 108, 109)):
            self.deliver(f"09:{minute:02}:01", price)
            if minute == 4:
                price = 106
                self.deliver("09:04:02", price)
            for second in (16, 31, 46):
                self.deliver(f"09:{minute:02}:{second}", price)
        self.deliver("09:06:01", 110)
        audit = self.terminal(self.start_quote())
        self.assertEqual(audit["state"]["feed"], "Completed")
        trade, = audit["state"]["trades"]
        self.assertEqual(trade["entry"]["trade_at"], instant("09:04:02").isoformat())
        self.assertEqual(trade["entry"]["basis"], "Observed REST last-trade price v1")
        self.assertEqual(trade["net_per_unit"], "3.80")
        self.assertEqual(audit["plan"]["poll_interval_seconds"], 1.0)
        samples = [event for event in audit["events"] if event["kind"] == "quote_sample"]
        self.assertEqual(len(samples), 26)
        self.assertTrue(all(event["bid_ask_spread_price_units"] == "0.25" for event in samples))
        self.assert_quote_routes(26)
        self.assertEqual([current[0] - previous[0] for previous, current in zip(self.requests, self.requests[1:])], [1.375] * 25)

    def test_authentication_and_entitlement_failures_stop_on_the_first_request(self):
        for status, code, category in ((401, "DH-901", "http_authentication"), (403, "DH-902", "http_access_denied")):
            with self.subTest(status=status):
                (self.auth_directory / "dhan-token.json").unlink(missing_ok=True)
                self.requests.clear()
                self.responses.put((status, {"status": "failure", "errorCode": code, "errorMessage": FAKE_TOKEN}, "09:00:01", None))
                audit = self.terminal(self.start_quote())
                failure, = [event for event in audit["events"] if event["kind"] == "transport_failure"]
                self.assertEqual((failure["category"], failure["http_status"], failure["dhan_error_code"]), (category, status, code))
                self.assertEqual(audit["state"]["feed"], "Unavailable")
                self.assertNotIn(FAKE_TOKEN.encode(), self.path.read_bytes())
                self.assert_quote_routes(1)

    def test_http_429_and_503_retry_with_strict_spacing_and_bounded_backoff(self):
        codes = (429, 503, 429, 503, 429, 503)
        for index, status in enumerate(codes):
            self.responses.put((status, {"status": "failed", "errorCode": FAKE_TOKEN}, "09:00:01", 3 if index == 0 else None))
        audit = self.terminal(self.start_quote())
        failures = [event for event in audit["events"] if event["kind"] == "transport_failure"]
        self.assertEqual([e["http_status"] for e in failures], list(codes))
        self.assertTrue(all(e["dhan_error_code"] == "unknown" for e in failures))
        self.assertIn("bounded retry", audit["events"][-1]["reason"])
        self.assert_quote_routes(6)
        self.assertEqual([b[0] - a[0] for a, b in zip(self.requests, self.requests[1:])], [3.375, 2.375, 4.375, 8.375, 16.375])

    def test_auth_retry_uses_rotated_token_with_strict_spacing_and_stops_on_second_rejection(self):
        for _ in range(2):
            self.responses.put((401, {"status": "failure", "errorCode": "DH-901", "errorMessage": FAKE_TOKEN}, "09:00:01", None))
        with patch.object(self.auth, "_issue", return_value=(ROTATED_TOKEN, 253402300000)) as issue:
            audit = self.terminal(self.start_quote())
        issue.assert_called_once()
        self.assertEqual(issue.call_args.args, (FAKE_TOKEN,))
        self.assert_quote_routes(2)
        self.assertEqual(self.quote_tokens, [FAKE_TOKEN, ROTATED_TOKEN])
        self.assertEqual(audit["state"]["feed"], "Unavailable")
        self.assertNotIn(ROTATED_TOKEN, json.dumps(audit))
        self.assertNotIn(ROTATED_TOKEN.encode(), self.path.read_bytes())

    def test_quote_auth_rotation_keeps_risk_position_and_rejects_an_old_trade(self):
        for minute, price in enumerate((4, 0.8, 0.9, 1.1, 1.25)):
            for second in ((1,) if minute == 4 else (1, 16, 31, 46)):
                self.deliver(f"09:{minute:02}:{second:02}", price)
        self.deliver("09:04:02", 1.3)
        self.responses.put((401, {"status": "failure", "errorCode": "DH-901"}, "09:04:15", None))
        self.deliver("09:04:14", 1.05, received="09:04:17")
        self.deliver("09:04:18", 1.1)
        rules = {"stop_loss": {"unit": "points", "value": "0.15"}, "take_profit": None}
        with patch.object(self.auth, "_issue", return_value=(ROTATED_TOKEN, 253402300000)) as issue, \
             patch.object(dhan_chart, "verified_tick_metadata", return_value=dhan_chart.tick_metadata("5.0000")):
            audit = self.terminal(self.start_quote(intrabar_risk=rules))
        issue.assert_called_once()
        self.assert_quote_routes(21)
        self.assertEqual(self.quote_tokens[-2:], [ROTATED_TOKEN, ROTATED_TOKEN])
        trade, = audit["state"]["trades"]
        self.assertEqual(trade["entry"]["generation"], 1)
        self.assertEqual(trade["exit"]["generation"], 2)
        self.assertEqual(trade["exit"]["trade_at"], instant("09:04:18").isoformat())
        self.assertEqual(trade["exit_reason"], "stop_loss")
        self.assertNotIn(ROTATED_TOKEN, json.dumps(audit))

    def test_stale_and_missing_trade_timestamps_cannot_refresh_freshness(self):
        self.deliver("09:00:01", 105)
        self.deliver("09:00:05", 211, received="09:00:30")
        self.deliver(None, 999, received="09:00:31")
        self.clock.pause_at = 3.125
        key = self.start_quote()

        def all_quotes():
            state = call(self.base, "status", key)["state"]
            return state if state["transport"]["quote_responses"] == 3 else None

        state = wait_for(all_quotes)
        self.assertEqual(state["feed"], "Stale data")
        self.assertEqual(state["last_trade"]["trade_at"], instant("09:00:01").isoformat())
        self.assertIsNone(state["position"])
        self.assertIn("WebSocket", call(self.base, "reconnect", key, status=409)["error"])
        self.assertEqual(call(self.base, "stop", key)["state"]["feed"], "Stopped")
        self.assert_quote_routes(3)

    def test_rest_rejects_mismatched_contract_without_a_request(self):
        call(self.base, "start", {**REQUEST, "transport": "rest_quote", "strike": "400"}, status=400)
        self.assertEqual(self.requests, [])


class DhanLivePacketTests(unittest.TestCase):
    def test_wire_price_time_subscription_and_rejections(self):
        tick = wire.decode(packet("09:04:01", 105.25), CONTRACT)
        self.assertEqual(tick.traded_at, instant("09:04:01"))
        self.assertEqual(str(tick.price), "105.25")
        self.assertEqual(wire.subscription(CONTRACT), {"RequestCode": 15, "InstrumentCount": 1,
            "InstrumentList": [{"ExchangeSegment": "MCX_COMM", "SecurityId": "586795"}]})
        for raw in (packet("09:04:01", 10, segment=2), packet("09:04:01", float("nan")), b"short", FAKE_TOKEN):
            with self.assertRaises(wire.FeedError) as error:
                wire.decode(raw, CONTRACT)
            self.assertNotIn(FAKE_TOKEN, str(error.exception))

    def test_message_uses_each_header_and_preserves_nontrade_packet_types(self):
        old_close = struct.pack("<BHBIfI", 6, 16, 5, 586795, 104, 0)
        status = struct.pack("<BHBI", 7, 8, 5, 0)
        decoded = wire.decode_message(old_close + status + CAPTURED_TICKER_PAIR, CONTRACT)
        self.assertEqual(decoded[:2], [(6, None), (7, None)])
        self.assertEqual([(code, tick.traded_at.isoformat()) for code, tick in decoded[2:]], [
            (2, "2026-12-17T17:10:48+05:30"), (2, "2026-12-17T17:10:10+05:30"),
        ])

    def test_message_rejects_invalid_packet_boundaries_and_identity(self):
        good = packet("09:04:01", 105.25)
        for suffix, category in (
            (good[:7], "malformed_packet"),
            (good[:-1], "malformed_packet"),
            (struct.pack("<BHBI", 2, 0, 5, 586795), "malformed_packet"),
            (struct.pack("<BHBI", 2, 8, 5, 586795), "malformed_packet"),
            (struct.pack("<BHBI", 7, 16, 5, 0) + bytes(8), "malformed_packet"),
            (packet("09:04:02", 104, key=586796), "contract_mismatch"),
            (packet("09:04:02", 104, segment=2), "contract_mismatch"),
            (struct.pack("<BHBI", 5, 12, 5, 586795) + bytes(4), "unexpected_packet"),
            (disconnect_packet(807), "malformed_packet"),
        ):
            with self.subTest(suffix=suffix, category=category), self.assertRaises(wire.FeedError) as error:
                wire.decode_message(good + suffix, CONTRACT)
            self.assertEqual(error.exception.category, category)
            self.assertFalse(error.exception.auth_rejected)

    @unittest.skipUnless(wire.websocket_client(), "Optional websockets dependency is needed for the transport regression")
    def test_pinned_tls_transport_never_retries_redirect_or_exposes_credentials(self):
        from websockets.datastructures import Headers
        from websockets.exceptions import InvalidStatus
        from websockets.http11 import Response

        def reject(uri, **kwargs):
            parsed = urlsplit(uri)
            self.assertEqual((parsed.scheme, parsed.hostname, parsed.path), ("wss", wire.HOST, "/"))
            self.assertEqual(parse_qs(parsed.query), {"version": ["2"], "authType": ["2"],
                             "clientId": [FAKE_CLIENT], "token": [FAKE_TOKEN]})
            self.assertIs(kwargs["sock"], raw.return_value.__enter__.return_value)
            self.assertIsNone(kwargs["proxy"])
            self.assertTrue(kwargs["logger"].disabled)
            self.assertTrue(kwargs["ssl"].check_hostname)
            self.assertIsNone(kwargs["ssl"].keylog_filename)
            self.assertEqual((kwargs["ping_interval"], kwargs["ping_timeout"]), (10, 15))
            raise InvalidStatus(Response(302, "Redirect", Headers([("Location", "https://rejected.invalid/" + FAKE_TOKEN)])))

        with patch.object(wire.socket, "create_connection") as raw, patch.object(wire, "websocket_client", return_value=reject):
            with self.assertRaises(wire.FeedError) as error, wire.connect_dhan(FAKE_CLIENT, FAKE_TOKEN):
                self.fail("Redirect must not open a market-data stream")
            raw.assert_called_once_with((wire.HOST, 443), timeout=5)
        self.assertFalse(error.exception.retry)
        self.assertNotIn(FAKE_TOKEN, str(error.exception))

    def test_only_documented_disconnect_reasons_are_retained(self):
        for reason in (800, *range(804, 815), 65535):
            with self.subTest(reason=reason):
                with self.assertRaises(wire.FeedError) as error:
                    wire.decode(disconnect_packet(reason), CONTRACT)
                failure = error.exception
                self.assertEqual(failure.diagnostics()["dhan_reason_code"], reason if reason != 65535 else "unknown")
                self.assertEqual(failure.retry, reason in (800, 65535))


@unittest.skipUnless(wire.websocket_client(), "Supported websockets dependency is needed for loopback tests")
class DhanLiveServerTests(unittest.TestCase):
    @contextmanager
    def loopback(self, handler, *, process_request=None, process_response=None, close_before_send=False, can_generate=False):
        from websockets.sync.server import serve

        connect = wire.websocket_client()
        dial = socket.create_connection
        subscriptions, connections, credentials = [], [], []

        def session(ws):
            if not close_before_send:
                message = ws.recv(timeout=3)
                self.assertIsInstance(message, str)
                subscriptions.append(json.loads(message))
            handler(ws)

        with tempfile.TemporaryDirectory() as temp, serve(
            session, "127.0.0.1", 0, process_request=process_request, process_response=process_response,
            close_timeout=.25, logger=wire.DISABLED_LOGGER,
        ) as upstream:
            port = upstream.socket.getsockname()[1]
            thread = threading.Thread(target=upstream.serve_forever, daemon=True)
            thread.start()

            def local_dial(address, timeout):
                self.assertEqual(address, (wire.HOST, 443))
                connections.append(address)
                return dial(("127.0.0.1", port), timeout)

            @contextmanager
            def local_connect(uri, **kwargs):
                # Exercise the installed client and real frames on loopback without provider TLS or auth.
                self.assertTrue(uri.startswith(f"wss://{wire.HOST}/?"))
                self.assertIsNone(kwargs["proxy"])
                credentials.append(parse_qs(urlsplit(uri).query)["token"][0])
                del kwargs["ssl"]
                with connect("ws" + uri[3:], **kwargs) as ws:
                    if close_before_send:
                        self.assertTrue(ws.wait_closed(timeout=3))
                    yield ws

            self.clock = FakeClock()
            self.clock.current = instant("09:00:01")
            self.path = Path(temp) / "live.sqlite"
            self.subscriptions, self.connections, self.socket_tokens = subscriptions, connections, credentials
            self.auth = dhan_auth.DhanAuth(FAKE_CLIENT, FAKE_TOKEN, "0123" if can_generate else "",
                                          "JBSWY3DPEHPK3PXP" if can_generate else "", directory=self.path.parent / "private")
            self.dashboard = live.Dashboard(Store(self.path), wire.Feed(lookup=lambda _: [CONTRACT]), self.clock, auth=self.auth)
            try:
                with patch.object(wire.socket, "create_connection", new=local_dial), \
                     patch.object(wire, "websocket_client", return_value=local_connect):
                    try:
                        yield
                    finally:
                        self.dashboard.shutdown()
                        if self.dashboard.worker is not None:
                            self.dashboard.worker.join(3)
                            self.assertFalse(self.dashboard.worker.is_alive())
            finally:
                upstream.shutdown()
                thread.join(3)
            self.assertEqual(subscriptions, [wire.subscription(CONTRACT)] * len(subscriptions))

    def terminal_audit(self):
        key = self.dashboard.start(REQUEST)["id"]
        wait_for(lambda: not self.dashboard.view(key, verify=False)["state"]["active"])
        return self.dashboard.view(key, export=True)

    def failures(self, audit):
        self.assertTrue(audit["verified"])
        return [event for event in audit["events"] if event["kind"] == "transport_failure"]

    def test_immediate_close_after_subscription_has_unknown_provider_reason_and_bounded_retries(self):
        with self.loopback(lambda ws: ws.close(1000, FAKE_TOKEN)):
            audit = self.terminal_audit()
            failures = self.failures(audit)
            self.assertEqual(len(failures), len(live.BACKOFF) + 1)
            self.assertEqual(len(self.subscriptions), len(failures))
            self.assertEqual(self.clock.waits, list(live.BACKOFF))
            for attempt, failure in enumerate(failures, 1):
                self.assertEqual((failure["attempt"], failure["stage"], failure["http_status"],
                                  failure["websocket_close_code"], failure["dhan_reason_code"]),
                                 (attempt, "receive", 101, 1000, "unknown"))
            self.assertEqual(audit["state"]["transport"]["packet_types"], {})
            self.assertIsNone(audit["state"]["transport"]["first_ticker"])

    def test_disconnect_packet_is_recorded_before_retry_both_after_subscribe_and_when_send_loses_the_race(self):
        for before_send, reason in ((False, 806), (True, 810)):
            with self.subTest(before_send=before_send):
                def close(ws):
                    if before_send:
                        ws.send(struct.pack("<BHBI", 7, 8, 5, 0))
                    ws.send(disconnect_packet(reason))
                    ws.close(1000, FAKE_TOKEN)

                with self.loopback(close, close_before_send=before_send):
                    audit = self.terminal_audit()
                    failure, = self.failures(audit)
                    self.assertEqual((failure["stage"], failure["category"], failure["http_status"],
                                      failure["websocket_close_code"], failure["dhan_packet_code"], failure["dhan_reason_code"]),
                                     ("subscribe" if before_send else "receive", "provider_disconnect", 101, 1000, 50, reason))
                    self.assertEqual(self.clock.waits, [])
                    self.assertEqual(len(self.connections), 1)
                    self.assertEqual(len(self.subscriptions), 0 if before_send else 1)
                    self.assertIsNone(audit["state"]["position"])

    def test_malformed_and_unexpected_frames_fail_closed(self):
        for message, category, packet_code in ((disconnect_packet(807)[:-1], "malformed_packet", 50),
                                               (struct.pack("<BHBI", 99, 8, 5, 586795), "unexpected_packet", "unknown"),
                                               (packet("09:00:01", 105) + b"short", "malformed_packet", "unknown"),
                                               (packet("09:00:01", 105) + packet("09:00:01", 106, key=586796),
                                                "contract_mismatch", "unknown"),
                                               (FAKE_TOKEN, "unexpected_frame", "unknown")):
            with self.subTest(category=category), self.loopback(lambda ws: ws.send(message)):
                audit = self.terminal_audit()
                failure, = self.failures(audit)
                self.assertEqual((failure["stage"], failure["category"], failure["http_status"],
                                  failure["dhan_packet_code"], failure["dhan_reason_code"]),
                                 ("decode", category, 101, packet_code, "unknown"))
                self.assertNotIn(FAKE_TOKEN, json.dumps(audit))
                self.assertEqual(self.clock.waits, [])
                self.assertEqual(audit["state"]["feed"], "Unavailable")
                self.assertIsNone(audit["state"]["last_trade"])
                self.assertEqual(audit["state"]["transport"]["packet_types"], {})

    def test_captured_messages_continue_with_out_of_order_and_duplicate_guards(self):
        next_message = threading.Event()

        def send(ws):
            ws.send(CAPTURED_TICKER_PAIR)
            if next_message.wait(3):
                ws.send(CAPTURED_TICKER_TRIPLE)
                ws.wait_closed(timeout=3)

        with self.loopback(send):
            self.clock.current = dt.datetime.fromisoformat("2026-12-17T17:10:49+05:30")
            key = self.dashboard.start({**REQUEST, "start": "17:10", "cutoff": "17:15", "end": "17:16", "max_age": 20})["id"]

            def received(count):
                state = self.dashboard.view(key, verify=False)["state"]
                return state if state["transport"]["packet_types"].get("ticker") == count else None

            state = wait_for(lambda: received(2))
            self.assertTrue(state["active"])
            self.assertEqual(state["feed"], "Timestamp rejected")
            self.assertEqual(state["last_trade"]["trade_at"], "2026-12-17T17:10:48+05:30")
            self.assertEqual(state["transport"]["last_ticker"]["trade_at"], "2026-12-17T17:10:10+05:30")
            self.clock.current = dt.datetime.fromisoformat("2026-12-17T17:11:02+05:30")
            next_message.set()
            state = wait_for(lambda: received(5))
            self.assertEqual(state["last_trade"]["trade_at"], "2026-12-17T17:11:01+05:30")
            self.assertEqual(state["feed"], "Warming up")
            self.dashboard.stop(key)
            audit = self.dashboard.view(key, export=True)
            self.assertEqual(self.failures(audit), [])
            self.assertEqual(len(self.connections), 1)
            self.assertEqual(audit["state"]["trades"], [])

    def test_provider_auth_disconnect_refreshes_and_resubscribes_with_new_token(self):
        def send(ws):
            if len(self.subscriptions) == 1:
                ws.send(disconnect_packet(807))
                ws.close(1008, FAKE_TOKEN)
            else:
                ws.send(packet("09:00:01", 105.25))
                ws.wait_closed(timeout=3)

        with self.loopback(send, can_generate=True):
            with patch.object(self.auth, "_issue", return_value=(ROTATED_TOKEN, 253402300000)) as issue:
                key = self.dashboard.start(REQUEST)["id"]
                wait_for(lambda: self.dashboard.view(key, verify=False)["state"]["transport"]["first_ticker"])
                self.dashboard.stop(key)
            issue.assert_called_once()
            self.assertEqual(issue.call_args.args, (FAKE_TOKEN,))
            audit = self.dashboard.view(key, export=True)
            self.assertEqual(self.socket_tokens, [FAKE_TOKEN, ROTATED_TOKEN])
            self.assertEqual(len(self.subscriptions), 2)
            self.assertEqual(self.failures(audit)[0]["dhan_reason_code"], 807)
            self.assertIsNone(audit["state"]["position"])
            self.assertNotIn(ROTATED_TOKEN, json.dumps(audit))
            self.assertNotIn(ROTATED_TOKEN.encode(), self.path.read_bytes())

    def test_active_websocket_renews_before_expiry_and_resets_continuity(self):
        clock = SimpleNamespace(epoch=int(time.time()))
        auth_time = SimpleNamespace(time=lambda: clock.epoch, monotonic=time.monotonic, sleep=time.sleep)
        seed = jwt(clock.epoch + 300)

        def send(ws):
            ws.send(packet("09:00:01", 105.25))
            ws.wait_closed(timeout=3)

        with self.loopback(send):
            manager = dhan_auth.DhanAuth(FAKE_CLIENT, seed, directory=self.path.parent / "private")
            self.dashboard.auth = manager
            with patch.object(dhan_auth, "time", auth_time), \
                 patch.object(manager, "_issue", return_value=(ROTATED_TOKEN, clock.epoch + 3600)) as issue:
                key = self.dashboard.start(REQUEST)["id"]
                wait_for(lambda: self.dashboard.view(key, verify=False)["state"]["transport"]["first_ticker"])
                clock.epoch += 250
                wait_for(lambda: len(self.subscriptions) == 2)
                self.dashboard.stop(key)
            issue.assert_called_once()
            self.assertEqual(issue.call_args.args, (seed,))
            audit = self.dashboard.view(key, export=True)
            self.assertEqual(self.socket_tokens, [seed, ROTATED_TOKEN])
            self.assertTrue(any("access token rotated" in event["reason"] for event in audit["events"]))
            self.assertIsNone(audit["state"]["position"])

    def test_transient_network_drop_reconnects_then_accepts_a_normal_ticker(self):
        def send(ws):
            if len(self.subscriptions) == 1:
                ws.socket.shutdown(socket.SHUT_RDWR)
            else:
                ws.send(struct.pack("<BHBIfI", 6, 16, 5, 586795, 104, 0))
                ws.send(packet("09:00:01", 105.25))
                ws.wait_closed(timeout=3)

        with self.loopback(send):
            key = self.dashboard.start(REQUEST)["id"]
            wait_for(lambda: self.dashboard.view(key, verify=False)["state"]["transport"]["first_ticker"])
            self.dashboard.stop(key)
            audit = self.dashboard.view(key, export=True)
            failure, = self.failures(audit)
            self.assertEqual((failure["stage"], failure["websocket_close_code"], failure["dhan_reason_code"]),
                             ("receive", 1006, "unknown"))
            self.assertEqual(self.clock.waits, [1])
            self.assertEqual(len(self.subscriptions), 2)
            self.assertEqual(audit["state"]["transport"]["packet_types"], {"previous_close": 1, "ticker": 1})
            self.assertEqual(audit["state"]["last_trade"]["trade_at"], instant("09:00:01").isoformat())

    def test_handshake_rejections_and_close_text_are_redacted_from_audit_db_and_logs(self):
        rejected_url = f"wss://rejected.invalid/?token={FAKE_TOKEN}&clientId={FAKE_CLIENT}"
        redaction_text = "provider-text-sentinel"
        header_name = "X-Provider-Header-Sentinel"

        def respond(ws, request, response):
            self.assertEqual(parse_qs(urlsplit(request.path).query), {"version": ["2"], "authType": ["2"],
                             "clientId": [FAKE_CLIENT], "token": [FAKE_TOKEN]})
            if status == 101:
                del response.headers["Upgrade"]
            else:
                response = ws.respond(HTTPStatus(status), redaction_text + " " + rejected_url)
            response.headers[header_name] = FAKE_CLIENT
            if status == 302:
                response.headers["Location"] = rejected_url
            return response

        for status, category in ((401, "http_authentication"), (403, "http_access_denied"),
                                 (302, "http_rejected"), (101, "invalid_handshake"), (None, "policy_violation")):
            logs = io.StringIO()
            with self.subTest(status=status), redirect_stdout(logs), redirect_stderr(logs), self.loopback(
                lambda ws: ws.close(1008, redaction_text + " " + FAKE_TOKEN),
                process_response=respond if status is not None else None,
            ):
                audit = self.terminal_audit()
                failure, = self.failures(audit)
                self.assertEqual((failure["stage"], failure["category"], failure["http_status"], failure["websocket_close_code"]),
                                 ("receive", category, 101, 1008) if status is None else
                                 ("handshake", category, status, "unknown"))
                self.assertEqual(len(self.connections), 1)
                self.assertEqual(self.clock.waits, [])
                saved = self.path.read_bytes() + json.dumps(audit).encode() + logs.getvalue().encode()
                for secret in (FAKE_CLIENT, FAKE_TOKEN, rejected_url, header_name, redaction_text, f"wss://{wire.HOST}"):
                    self.assertNotIn(secret.encode(), saved)
