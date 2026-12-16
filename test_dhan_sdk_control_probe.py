import contextlib
import io
import json
import socket
import struct
import threading
import time
import unittest
from http import HTTPStatus
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import dhanhq.marketfeed as sdk
from websockets.sync.server import serve

import dhan_sdk_control_probe as control


CLIENT = "fixture-client-sentinel"
TOKEN = "fixture-token-sentinel.XYZ"
CLOSE_TEXT = "provider-text-sentinel"
EXACT = {"RequestCode": 15, "InstrumentCount": 1, "InstrumentList": [{"ExchangeSegment": "MCX_COMM", "SecurityId": "586795"}]}


def ticker(epoch, *, key=586795, segment=5):
    return struct.pack("<BHBIfI", 2, 16, segment, key, 105.25, epoch)


class ControlProbeTests(unittest.TestCase):
    @contextlib.contextmanager
    def loopback(self, handler, **server_options):
        actual_connect = control.connect_once
        self.dials = []
        with serve(handler, "127.0.0.1", 0, logger=control.LOGGER, close_timeout=.25, **server_options) as server:
            port = server.socket.getsockname()[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()

            def dial(uri, **options):
                parts = urlsplit(uri)
                self.assertEqual((parts.scheme, parts.hostname), ("wss", "api-feed.dhan.co"))
                self.assertEqual(parse_qs(parts.query), {"version": ["2"], "clientId": [CLIENT],
                                 "token": [TOKEN], "authType": ["2"]})
                self.assertIsNone(options["proxy"])
                self.assertTrue(options["ssl"].check_hostname)
                self.assertIsNone(options["ssl"].keylog_filename)
                del options["ssl"]  # Only the fixture dial is plaintext loopback.
                self.dials.append(1)
                return actual_connect(f"ws://127.0.0.1:{port}/?{parts.query}", **options)

            try:
                with patch.object(control, "connect_once", side_effect=dial):
                    yield
            finally:
                server.shutdown()
                thread.join(2)
            self.assertEqual(self.dials, [1])

    def exercise(self, **options):
        result = control.result_template()
        output = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            control.probe(CLIENT, TOKEN, result, **options)
        self.assertEqual(output.getvalue(), "")
        serialized = json.dumps(result)
        for secret in (CLIENT, TOKEN, CLOSE_TEXT, "wss://", "https://", "X-Provider-Sentinel", "Traceback"):
            self.assertNotIn(secret, serialized)
        return result

    def test_sdk_accepts_only_the_matching_fresh_ticker_and_closes(self):
        requested, closed = [], threading.Event()
        epoch = int(time.time())

        def serve_ticker(ws):
            message = ws.recv(timeout=2)
            self.assertIsInstance(message, str)
            requested.append(json.loads(message))
            ws.send(CLOSE_TEXT + TOKEN)
            ws.send(b"\x02")
            ws.send(ticker(epoch - 40))
            ws.send(ticker(epoch, key=586796))
            ws.send(ticker(epoch, segment=2))
            ws.send(ticker(epoch))
            if ws.wait_closed(timeout=2):
                closed.set()

        with self.loopback(serve_ticker):
            result = self.exercise()
            self.assertTrue(closed.wait(2))
        self.assertEqual(requested, [EXACT])
        self.assertEqual(result["subscription"], {**EXACT, "sent": True})
        self.assertEqual(result["status"], "matching_ticker")
        self.assertEqual(result["first_matching_tick_ist"], control.dt.datetime.fromtimestamp(epoch, control.IST).isoformat())
        self.assertEqual(result["http_status"], 101)
        self.assertEqual(result["websocket_close_code"], control.UNKNOWN)

    def test_101_then_abnormal_close_records_1006_with_unknown_provider_reason(self):
        subscriptions = []

        def drop(ws):
            subscriptions.append(json.loads(ws.recv(timeout=2)))
            ws.socket.shutdown(socket.SHUT_RDWR)

        with self.loopback(drop):
            result = self.exercise()
        self.assertEqual(subscriptions, [EXACT])
        self.assertEqual((result["status"], result["http_status"], result["websocket_close_code"],
                          result["dhan_reason_code"], result["first_matching_tick_ist"]),
                         ("websocket_closed", 101, 1006, control.UNKNOWN, control.UNKNOWN))

    def test_disconnect_packet_is_retained_if_the_sdk_send_loses_the_close_race(self):
        subscribe = sdk.MarketFeed.subscribe_instruments

        async def wait_for_close_then_send(feed):
            await feed.ws.wait_closed()
            await subscribe(feed)

        def reject(ws):
            ws.send(struct.pack("<BHBIH", 50, 10, 0, 0, 810))
            ws.close(1008, CLOSE_TEXT + TOKEN)

        with self.loopback(reject), patch.object(sdk.MarketFeed, "subscribe_instruments", wait_for_close_then_send):
            result = self.exercise()
        self.assertFalse(result["subscription"]["sent"])
        self.assertEqual((result["status"], result["http_status"], result["websocket_close_code"],
                          result["dhan_packet_code"], result["dhan_reason_code"]), ("provider_disconnect", 101, 1008, 50, 810))

    def test_disconnect_packet_and_close_after_subscribe_are_sanitized(self):
        def reject(ws):
            self.assertEqual(json.loads(ws.recv(timeout=2)), EXACT)
            ws.send(struct.pack("<BHBIH", 50, 10, 0, 0, 806))
            ws.close(1000, CLOSE_TEXT + CLIENT)

        with self.loopback(reject):
            result = self.exercise()
        self.assertTrue(result["subscription"]["sent"])
        self.assertEqual((result["status"], result["http_status"], result["websocket_close_code"],
                          result["dhan_packet_code"], result["dhan_reason_code"]), ("provider_disconnect", 101, 1000, 50, 806))

    def test_redirect_is_not_followed_and_http_rejections_are_sanitized(self):
        requests = []

        def reject(ws, request):
            requests.append(1)
            response = ws.respond(status, CLOSE_TEXT + TOKEN)
            response.headers["X-Provider-Sentinel"] = CLIENT
            if status == HTTPStatus.FOUND:
                response.headers["Location"] = f"/redirect?token={TOKEN}"
            return response

        for status in (HTTPStatus.FOUND, HTTPStatus.FORBIDDEN):
            with self.subTest(status=status), self.loopback(lambda _: None, process_request=reject):
                result = self.exercise()
                self.assertFalse(result["subscription"]["sent"])
                self.assertEqual((result["status"], result["http_status"], result["websocket_close_code"]),
                                 ("handshake_rejected", status, control.UNKNOWN))
        self.assertEqual(requests, [1, 1])

    def test_timeout_closes_one_idle_subscription(self):
        closed = threading.Event()

        def idle(ws):
            self.assertEqual(json.loads(ws.recv(timeout=2)), EXACT)
            if ws.wait_closed(timeout=2):
                closed.set()

        with self.loopback(idle):
            result = self.exercise(timeout=.3)
            self.assertTrue(closed.wait(2))
        self.assertEqual((result["status"], result["http_status"], result["first_matching_tick_ist"]),
                         ("no_fresh_ticker", 101, control.UNKNOWN))

    def test_master_requires_unique_exact_contract_and_id(self):
        columns = "EXCH_ID,SEGMENT,SECURITY_ID,INSTRUMENT,UNDERLYING_SYMBOL,SYMBOL_NAME,SM_EXPIRY_DATE,STRIKE_PRICE,OPTION_TYPE\n"
        exact = "MCX,M,586795,OPTFUT,NATGASMINI,NATGASMINI,2026-12-23,375.00,CE\n"
        other_id = exact.replace("586795", "586796")
        other_side = exact.replace(",CE", ",PE")
        self.assertTrue(control.master_matches(io.StringIO(columns + exact)))
        for rows in (exact + other_id, exact + other_side, other_id, other_side):
            self.assertFalse(control.master_matches(io.StringIO(columns + rows)))

    def test_master_refusal_or_unavailable_hidden_input_never_opens_socket(self):
        with patch.object(control.sys, "argv", ["probe", "--market-open"]), \
             patch.object(control.sys.stdin, "isatty", return_value=True), \
             patch.object(control, "probe") as probe, \
             patch.object(control, "current_master_matches", return_value=False) as master, \
             patch.object(control.getpass, "getpass") as prompt:
            with patch.object(control, "EXPIRY", control.dt.date.max):
                self.assertEqual(control.run(control.result_template()), "contract_not_confirmed")
                prompt.assert_not_called()
                master.return_value = True
                prompt.side_effect = control.getpass.GetPassWarning(TOKEN)
                self.assertEqual(control.run(control.result_template()), "hidden_input_unavailable")
            probe.assert_not_called()
