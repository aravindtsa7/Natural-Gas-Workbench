import getpass
"""Standalone read-only DhanHQ v2 WebSocket isolation diagnostic probe."""

import argparse
import contextlib
import importlib.metadata
import inspect
import io
import json
import logging
import re
import socket
import ssl
import struct
import sys
import threading
import time
import warnings
from dataclasses import dataclass, field
from urllib.parse import urlencode, urlsplit


HOST = "api-feed.dhan.co"
PORT = 443
HEADER_STRUCT = struct.Struct("<BHBI")
DISCONNECT_STRUCT = struct.Struct("<BHBIH")
TICKER_SIZE = 16
PACKET_NAMES = {
    2: "Ticker",
    3: "Market Depth",
    4: "Quote",
    5: "OI",
    6: "Previous Close",
    7: "Market Status",
    8: "Full",
    50: "Disconnect",
}
DISCONNECT_REASONS = {
    800: "internal_data_service_error",
    804: "instrument_limit_exceeded",
    805: "connection_or_request_limit_reached",
    806: "data_api_entitlement_unavailable",
    807: "access_token_expired",
    808: "authentication_rejected",
    809: "invalid_access_token",
    810: "invalid_client_id",
    811: "invalid_expiry_date",
    812: "invalid_date_format",
    813: "invalid_security_id",
    814: "invalid_request",
}
DISABLED_LOGGER = logging.Logger("dhan_ws_isolation_probe.disabled")
DISABLED_LOGGER.disabled = True


def env_versions():
    try:
        dhanhq_ver = importlib.metadata.version("dhanhq")
    except importlib.metadata.PackageNotFoundError:
        dhanhq_ver = "not_installed"
    try:
        ws_ver = importlib.metadata.version("websockets")
    except importlib.metadata.PackageNotFoundError:
        ws_ver = "not_installed"
    return {
        "python": sys.version.split()[0],
        "dhanhq": dhanhq_ver,
        "websockets": ws_ver,
    }


def tls_context():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.load_default_certs()
    return ctx


def http_status(response):
    code = getattr(response, "status_code", None)
    return code if type(code) is int and 100 <= code <= 599 else None


def inspect_binary_payload(data, elapsed_ms):
    entry = {"type": "binary", "len": len(data), "ms": round(elapsed_ms, 2)}
    if not data:
        return entry, None, False
    packet_code = data[0]
    packet_name = PACKET_NAMES.get(packet_code, f"Unknown({packet_code})")
    entry["packet_code"] = packet_code
    entry["packet_name"] = packet_name
    if len(data) >= HEADER_STRUCT.size:
        _, _, segment, security_id = HEADER_STRUCT.unpack_from(data)
        entry["segment"] = segment
        entry["security_id"] = security_id
    disconnect_code = None
    if packet_code == 50 and len(data) >= DISCONNECT_STRUCT.size:
        _, _, _, _, reason = DISCONNECT_STRUCT.unpack_from(data)
        disconnect_code = reason
        entry["dhan_reason_code"] = reason
        entry["dhan_reason"] = DISCONNECT_REASONS.get(reason, "unknown_reason")
    is_ticker = packet_code == 2 and len(data) >= TICKER_SIZE
    return entry, disconnect_code, is_ticker


@dataclass
class FrameObserver:
    start_mono: float = field(default_factory=time.perf_counter)
    lock: threading.Lock = field(default_factory=threading.Lock)
    ping_count: int = 0
    pong_count: int = 0
    frames: list = field(default_factory=list)
    dhan_disconnect_codes: list = field(default_factory=list)
    close_frames: list = field(default_factory=list)
    first_tick_packet_type: str | None = None

    def mark_start(self):
        with self.lock:
            self.start_mono = time.perf_counter()

    def elapsed_ms(self):
        with self.lock:
            return round((time.perf_counter() - self.start_mono) * 1000.0, 2)

    def record_frame(self, frame):
        from websockets.frames import Opcode

        with self.lock:
            ms = round((time.perf_counter() - self.start_mono) * 1000.0, 2)
            opcode = frame.opcode
            data = bytes(frame.data)
            if opcode is Opcode.PING:
                self.ping_count += 1
                self.frames.append({"type": "ping", "len": len(data), "ms": ms})
            elif opcode is Opcode.PONG:
                self.pong_count += 1
                self.frames.append({"type": "pong", "len": len(data), "ms": ms})
            elif opcode is Opcode.CLOSE:
                code = struct.unpack("!H", data[:2])[0] if len(data) >= 2 else None
                self.close_frames.append({"code": code, "ms": ms})
                self.frames.append({"type": "close", "code": code, "ms": ms})
            elif opcode is Opcode.TEXT:
                # Never store text payload contents.
                self.frames.append({"type": "text", "len": len(data), "ms": ms})
            elif opcode is Opcode.BINARY:
                entry, disconnect_code, is_ticker = inspect_binary_payload(data, ms)
                self.frames.append(entry)
                if disconnect_code is not None and disconnect_code not in self.dhan_disconnect_codes:
                    self.dhan_disconnect_codes.append(disconnect_code)
                if is_ticker and self.first_tick_packet_type is None:
                    self.first_tick_packet_type = "Ticker (2)"
            else:
                self.frames.append({"type": f"opcode_{int(opcode)}", "len": len(data), "ms": ms})


def build_observing_connection_class(observer):
    from websockets.frames import Frame
    from websockets.sync.client import ClientConnection

    class ObservingClientConnection(ClientConnection):
        def process_event(self, event):
            super().process_event(event)
            if isinstance(event, Frame):
                observer.record_frame(event)

    return ObservingClientConnection


def open_ws_connection(uri, observer, *, ssl_context=None, open_timeout=10.0):
    from websockets.sync.client import connect

    parts = urlsplit(uri)
    port = parts.port or (443 if parts.scheme == "wss" else 80)
    raw = socket.create_connection((parts.hostname, port), timeout=open_timeout)

    obs_cls = build_observing_connection_class(observer)
    captured = {"conn": None}

    def create_conn(*args, **kwargs):
        conn = obs_cls(*args, **kwargs)
        captured["conn"] = conn
        return conn

    params = inspect.signature(connect).parameters
    kwargs = {
        "sock": raw,
        "logger": DISABLED_LOGGER,
        "compression": None,
        "open_timeout": open_timeout,
        "close_timeout": 1.0,
        "ping_interval": 10.0,
        "ping_timeout": 15.0,
        "max_size": 4096,
    }
    if parts.scheme == "wss":
        kwargs["ssl"] = ssl_context if ssl_context is not None else tls_context()
    if "proxy" in params:
        kwargs["proxy"] = None
    if "legacy" in params:
        kwargs["legacy"] = False
    if "create_connection" in params:
        kwargs["create_connection"] = create_conn

    return connect(uri, **kwargs), captured, raw


def drain_buffered(ws, observer, record_from_recv=False):
    from websockets.exceptions import ConnectionClosed

    while True:
        try:
            msg = ws.recv(timeout=0)
        except (ConnectionClosed, TimeoutError, OSError):
            break
        if record_from_recv and isinstance(msg, bytes):
            entry, disconnect_code, is_ticker = inspect_binary_payload(msg, observer.elapsed_ms())
            if disconnect_code is not None and disconnect_code not in observer.dhan_disconnect_codes:
                observer.dhan_disconnect_codes.append(disconnect_code)
            if is_ticker and observer.first_tick_packet_type is None:
                observer.first_tick_packet_type = "Ticker (2)"
            if not observer.frames:
                observer.frames.append(entry)


def close_code_from_exc(exc, ws):
    if getattr(exc, "rcvd", None) is not None:
        return int(exc.rcvd.code)
    ws_code = getattr(ws, "close_code", None) if ws is not None else None
    return int(ws_code) if ws_code is not None else 1006


def run_single_test(test_id, uri, *, subscription_payload=None, timeout_s=15.0, ssl_context=None):
    from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidURI

    observer = FrameObserver()
    result = {
        "test": test_id,
        "segment": subscription_payload["InstrumentList"][0]["ExchangeSegment"] if subscription_payload else "none",
        "security_id": subscription_payload["InstrumentList"][0]["SecurityId"] if subscription_payload else "none",
        "http_status": None,
        "subscription_sent": False if subscription_payload else None,
        "stayed_open": False,
        "first_tick_received": False if subscription_payload else None,
        "first_tick_packet_type": None,
        "close_code": None,
        "elapsed_ms": None,
        "ping_count": 0,
        "pong_count": 0,
        "dhan_disconnect_codes": [],
        "received_frames": [],
        "recv_exc_type": None,
        "outcome": "not_started",
    }

    ws_cm = None
    captured = {"conn": None}
    raw_sock = None
    try:
        ws_cm, captured, raw_sock = open_ws_connection(uri, observer, ssl_context=ssl_context, open_timeout=10.0)
        with ws_cm as ws:
            observer.mark_start()
            result["http_status"] = http_status(getattr(ws, "response", None))
            if subscription_payload is not None:
                ws.send(json.dumps(subscription_payload))
                observer.mark_start()
                result["subscription_sent"] = True

            deadline = time.perf_counter() + timeout_s
            while True:
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    result["elapsed_ms"] = round(timeout_s * 1000.0, 2)
                    if subscription_payload is None:
                        result["stayed_open"] = True
                        result["outcome"] = "stayed_open"
                    else:
                        result["outcome"] = "timeout_no_tick"
                    break
                try:
                    msg = ws.recv(timeout=remaining)
                except TimeoutError:
                    result["elapsed_ms"] = round(timeout_s * 1000.0, 2)
                    if subscription_payload is None:
                        result["stayed_open"] = True
                        result["outcome"] = "stayed_open"
                    else:
                        result["outcome"] = "timeout_no_tick"
                    break

                if isinstance(msg, bytes) and msg:
                    code = msg[0]
                    if code == 50:
                        result["elapsed_ms"] = observer.elapsed_ms()
                        result["outcome"] = "dhan_disconnect"
                        wait_closed = getattr(ws, "wait_closed", None)
                        if wait_closed is not None:
                            wait_closed(timeout=0.25)
                        ws_code = getattr(ws, "close_code", None)
                        if ws_code is not None:
                            result["close_code"] = int(ws_code)
                        break
                    if subscription_payload is not None and code == 2 and len(msg) >= TICKER_SIZE:
                        result["elapsed_ms"] = observer.elapsed_ms()
                        result["first_tick_received"] = True
                        result["first_tick_packet_type"] = "Ticker (2)"
                        result["outcome"] = "first_tick_received"
                        break

            # Capture any already-arrived recv_exc if connection closed cleanly after loop.
            if result["close_code"] is None:
                ws_code = getattr(ws, "close_code", None)
                if ws_code is not None:
                    result["close_code"] = int(ws_code)
            recv_exc = getattr(ws, "recv_exc", None)
            if recv_exc is not None:
                result["recv_exc_type"] = type(recv_exc).__name__

    except ConnectionClosed as exc:
        conn = captured.get("conn")
        if result["http_status"] is None and conn is not None:
            result["http_status"] = http_status(getattr(conn, "response", None))
        if conn is not None:
            drain_buffered(conn, observer, record_from_recv=False)
        result["elapsed_ms"] = observer.elapsed_ms()
        result["close_code"] = close_code_from_exc(exc, conn)
        recv_exc = getattr(conn, "recv_exc", None) if conn is not None else None
        result["recv_exc_type"] = type(recv_exc).__name__ if recv_exc is not None else type(exc).__name__
        result["outcome"] = "dhan_disconnect" if observer.dhan_disconnect_codes else "websocket_closed"
    except (InvalidHandshake, InvalidURI, OSError, TimeoutError) as exc:
        conn = captured.get("conn")
        if conn is not None:
            result["http_status"] = http_status(getattr(conn, "response", None))
        result["elapsed_ms"] = observer.elapsed_ms()
        result["recv_exc_type"] = type(exc).__name__
        result["outcome"] = "handshake_or_network_error"
    finally:
        if raw_sock is not None:
            with contextlib.suppress(OSError):
                raw_sock.close()
        with observer.lock:
            result["ping_count"] = observer.ping_count
            result["pong_count"] = observer.pong_count
            result["dhan_disconnect_codes"] = list(observer.dhan_disconnect_codes)
            result["received_frames"] = list(observer.frames[:25])
            if result["first_tick_packet_type"] is None and observer.first_tick_packet_type is not None:
                result["first_tick_packet_type"] = observer.first_tick_packet_type

    return result


def build_dhan_uri(client_id, token):
    return f"wss://{HOST}/?" + urlencode({
        "version": "2",
        "token": token,
        "clientId": client_id,
        "authType": "2",
    })


def run_tests(tests_to_run, uri, *, timeout_s=15.0, nse_security_id="1333", ssl_context=None):
    specs = {
        "A": None,
        "B": {"RequestCode": 15, "InstrumentCount": 1, "InstrumentList": [{"ExchangeSegment": "NSE_EQ", "SecurityId": str(nse_security_id)}]},
        "C": {"RequestCode": 15, "InstrumentCount": 1, "InstrumentList": [{"ExchangeSegment": "MCX_COMM", "SecurityId": "586795"}]},
    }
    results = []
    for test_id in tests_to_run:
        results.append(run_single_test(test_id, uri, subscription_payload=specs[test_id], timeout_s=timeout_s, ssl_context=ssl_context))
    return results


def format_markdown_table(results):
    headers = [
        "Test",
        "Segment / SecurityId",
        "HTTP",
        "Sub Sent",
        "Close Code",
        "Elapsed (ms)",
        "First Tick",
        "Packet / Disconnect",
        "Frames / Pings",
    ]
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---"] * len(headers)) + " |",
    ]
    for r in results:
        seg_sec = f"{r['segment']} / {r['security_id']}" if r["segment"] != "none" else "none (connect-only)"
        sub_sent = "N/A" if r["subscription_sent"] is None else ("yes" if r["subscription_sent"] else "no")
        first_tick = "N/A" if r["first_tick_received"] is None else ("yes" if r["first_tick_received"] else "no")
        close_col = str(r["close_code"]) if r["close_code"] is not None else ("open" if r["stayed_open"] else "none")
        pkt_parts = []
        if r["first_tick_packet_type"]:
            pkt_parts.append(r["first_tick_packet_type"])
        if r["dhan_disconnect_codes"]:
            pkt_parts.append("disconnect:" + ",".join(str(c) for c in r["dhan_disconnect_codes"]))
        pkt_col = "; ".join(pkt_parts) if pkt_parts else r["outcome"]
        frame_summary = f"frames={len(r['received_frames'])}, ping={r['ping_count']}, pong={r['pong_count']}"
        row = [
            r["test"],
            seg_sec,
            str(r["http_status"]) if r["http_status"] is not None else "unknown",
            sub_sent,
            close_col,
            str(r["elapsed_ms"]),
            first_tick,
            pkt_col,
            frame_summary,
        ]
        lines.append("| " + " | ".join(row) + " |")
    return "\n".join(lines)


def run_self_test():
    from websockets.sync.server import serve

    sentinel_client = "sentinel-client-id-123"
    sentinel_token = "sentinel-token-secret.xyz"
    sentinel_close_text = "sentinel-provider-secret-text"
    results = []

    def serve_test_a(ws):
        ws.ping(b"hb")
        time.sleep(0.25)

    def serve_test_b_disconnect(ws):
        ws.recv(timeout=2)
        ws.send(struct.pack("<BHBIH", 50, 10, 0, 0, 806))
        ws.close(1008, sentinel_close_text + sentinel_token)

    def serve_test_b_ticker(ws):
        ws.recv(timeout=2)
        ws.send(struct.pack("<BHBIfI", 2, 16, 1, 1333, 1650.25, int(time.time())))
        time.sleep(0.1)

    def serve_test_c_drop(ws):
        ws.recv(timeout=2)
        ws.socket.shutdown(socket.SHUT_RDWR)

    scenarios = [
        ("A", serve_test_a, None, 0.2),
        ("B", serve_test_b_disconnect, {"RequestCode": 15, "InstrumentCount": 1, "InstrumentList": [{"ExchangeSegment": "NSE_EQ", "SecurityId": "1333"}]}, 2.0),
        ("B", serve_test_b_ticker, {"RequestCode": 15, "InstrumentCount": 1, "InstrumentList": [{"ExchangeSegment": "NSE_EQ", "SecurityId": "1333"}]}, 2.0),
        ("C", serve_test_c_drop, {"RequestCode": 15, "InstrumentCount": 1, "InstrumentList": [{"ExchangeSegment": "MCX_COMM", "SecurityId": "586795"}]}, 2.0),
    ]

    for label, handler, payload, timeout_s in scenarios:
        with serve(handler, "127.0.0.1", 0, logger=DISABLED_LOGGER, close_timeout=0.25) as server:
            port = server.socket.getsockname()[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                uri = f"ws://127.0.0.1:{port}/?" + urlencode({
                    "version": "2",
                    "token": sentinel_token,
                    "clientId": sentinel_client,
                    "authType": "2",
                })
                res = run_single_test(label, uri, subscription_payload=payload, timeout_s=timeout_s)
                results.append(res)
            finally:
                server.shutdown()
                thread.join(2)

    r_a, r_b_disc, r_b_tick, r_c_drop = results
    assert r_a["http_status"] == 101 and r_a["stayed_open"] is True and r_a["ping_count"] >= 1, r_a
    assert r_b_disc["http_status"] == 101 and r_b_disc["dhan_disconnect_codes"] == [806] and r_b_disc["close_code"] == 1008, r_b_disc
    assert r_b_tick["http_status"] == 101 and r_b_tick["first_tick_received"] is True and r_b_tick["first_tick_packet_type"] == "Ticker (2)", r_b_tick
    assert r_c_drop["http_status"] == 101 and r_c_drop["close_code"] == 1006, r_c_drop

    rendered = json.dumps({"versions": env_versions(), "results": results}) + "\n" + format_markdown_table(results)
    for forbidden in (sentinel_client, sentinel_token, sentinel_close_text, "wss://", "ws://"):
        assert forbidden not in rendered, f"Forbidden secret leaked: {forbidden}"
    print("SELF_TEST_OK")
    print(format_markdown_table(results))
    return 0


def read_masked_credentials():
    if not sys.stdin.isatty():
        raise RuntimeError("interactive_terminal_required")
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        client_id = getpass.getpass("Dhan client ID (hidden): ")
        token = getpass.getpass("Dhan access token (hidden): ")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", client_id) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,4096}", token):
        raise ValueError("invalid_credential_format")
    return client_id, token


def parse_args(argv):
    parser = argparse.ArgumentParser(description="Read-only Dhan v2 WebSocket isolation diagnostic.")
    parser.add_argument("--tests", default="A,B,C", help="Comma-separated subset of A,B,C (default: A,B,C)")
    parser.add_argument("--timeout", type=float, default=15.0, help="Seconds to wait per test (default: 15.0)")
    parser.add_argument("--nse-security-id", default="1333", help="NSE_EQ SecurityId for Test B (default: 1333)")
    parser.add_argument("--self-test", action="store_true", help="Run offline loopback verification")
    return parser.parse_args(argv)


def main(argv=None):
    logging.disable(logging.CRITICAL)
    args = parse_args(argv if argv is not None else sys.argv[1:])
    if args.self_test:
        return run_self_test()

    tests_to_run = [t.strip().upper() for t in args.tests.split(",") if t.strip()]
    if not tests_to_run or any(t not in {"A", "B", "C"} for t in tests_to_run):
        print(json.dumps({"error": "invalid_tests_selection"}))
        return 2

    try:
        client_id, token = read_masked_credentials()
    except (getpass.GetPassWarning, EOFError, RuntimeError, ValueError) as exc:
        print(json.dumps({"versions": env_versions(), "error": type(exc).__name__}))
        return 1
    except KeyboardInterrupt:
        print(json.dumps({"versions": env_versions(), "error": "cancelled"}))
        return 1

    uri = build_dhan_uri(client_id, token)
    # Clear credential locals as soon as URI is constructed.
    del client_id, token
    results = run_tests(tests_to_run, uri, timeout_s=args.timeout, nse_security_id=args.nse_security_id)
    del uri

    versions = env_versions()
    print(json.dumps({"versions": versions, "results": results}, indent=2))
    print()
    print(format_markdown_table(results))
    return 0


if __name__ == "__main__":
    sys.exit(main())
