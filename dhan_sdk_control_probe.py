"""Standalone one-shot DhanHQ v2 market-data control. Run with --market-open."""

import asyncio
import csv
import datetime as dt
import getpass
import importlib.metadata
import io
import json
import logging
import math
import re
import ssl
import struct
import sys
import warnings
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch
from urllib.request import HTTPSHandler, ProxyHandler, build_opener


IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
EXPIRY = dt.date(2026, 12, 23)
SECURITY_ID = "586795"
MASTER = "https://images.dhan.co/api-data/api-scrip-master-detailed.csv"
MASTER_COLUMNS = {"EXCH_ID", "SEGMENT", "SECURITY_ID", "INSTRUMENT", "UNDERLYING_SYMBOL", "SYMBOL_NAME",
                  "SM_EXPIRY_DATE", "STRIKE_PRICE", "OPTION_TYPE"}
DISCONNECT = struct.Struct("<BHBIH")
DOCUMENTED_REASONS = {800, *range(804, 815)}
UNKNOWN = "unknown"
LOGGER = logging.Logger("dhan_sdk_control")
LOGGER.disabled = True


def result_template():
    return {"status": "not_started", "subscription": {"sent": False, "RequestCode": 15, "InstrumentCount": 1,
            "InstrumentList": [{"ExchangeSegment": "MCX_COMM", "SecurityId": SECURITY_ID}]},
            "first_matching_tick_ist": UNKNOWN, "http_status": UNKNOWN, "websocket_close_code": UNKNOWN,
            "dhan_packet_code": UNKNOWN, "dhan_reason_code": UNKNOWN}


def master_matches(stream):
    reader = csv.DictReader(stream, strict=True)
    columns = reader.fieldnames or []
    if not MASTER_COLUMNS.issubset(columns) or len(columns) != len(set(columns)):
        return False
    ids, matching = 0, []
    for row in reader:
        if (row["EXCH_ID"], row["SEGMENT"]) != ("MCX", "M"):
            continue
        key = row["SECURITY_ID"]
        ids += key == SECURITY_ID
        if (row["INSTRUMENT"], row["UNDERLYING_SYMBOL"], row["SYMBOL_NAME"], row["SM_EXPIRY_DATE"], row["OPTION_TYPE"]) != (
            "OPTFUT", "NATGASMINI", "NATGASMINI", EXPIRY.isoformat(), "CE"
        ):
            continue
        if Decimal(row["STRIKE_PRICE"]) == 375:
            matching.append(key)
    return ids == 1 and matching == [SECURITY_ID]


def tls_context():
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_default_certs()
    return context


def current_master_matches():
    public = build_opener(ProxyHandler({}), HTTPSHandler(context=tls_context()))
    with public.open(MASTER, timeout=8) as response:
        if response.status != 200:
            return False
        with io.TextIOWrapper(response, encoding="utf-8-sig", newline="") as stream:
            return master_matches(stream)


def connect_once(uri, **options):
    from websockets.asyncio.client import connect

    class NoRedirect(connect):
        def process_redirect(self, exc):
            return exc

    return NoRedirect(uri, **options)


def fresh_ticker(data, mcx):
    if not data or data.get("type") != "Ticker Data":
        return None
    if data["exchange_segment"] != mcx or data["security_id"] != int(SECURITY_ID):
        return None
    traded = data["LTT"]
    price = float(data["LTP"])
    age = (dt.datetime.now(IST) - traded).total_seconds()
    return traded if math.isfinite(price) and price > 0 and 0 <= age <= 20 else None


def probe(client_id, token, result, timeout=30):
    import dhanhq.marketfeed as sdk
    import websockets
    from websockets.asyncio.client import ClientConnection
    from websockets.exceptions import ConnectionClosed, InvalidHandshake

    connection = None
    tls = tls_context()

    def capture_connection(*args, **kwargs):
        nonlocal connection
        connection = ClientConnection(*args, **kwargs)
        return connection

    def dial(uri):
        return connect_once(uri, ssl=tls, proxy=None, logger=LOGGER, open_timeout=10, close_timeout=1,
                            create_connection=capture_connection)

    class ControlFeed(sdk.MarketFeed):
        def process_data(self, message):
            if isinstance(message, bytes) and len(message) == 16 and message[0] == 2:
                return super().process_data(message)
            if isinstance(message, bytes) and len(message) == DISCONNECT.size and message[0] == 50:
                super().process_data(message)
            return None

        def utc_time(self, epoch):
            # The installed SDK otherwise strips the date from the timestamp.
            return dt.datetime.fromtimestamp(epoch, IST)

        def server_disconnection(self, message):
            result["dhan_packet_code"] = 50
            reason = DISCONNECT.unpack(message)[-1]
            if reason in DOCUMENTED_REASONS:
                result["dhan_reason_code"] = reason

    # MarketFeed needs just these two getters. No login or REST client is constructed.
    credentials = SimpleNamespace(get_client_id=lambda: client_id, get_access_token=lambda: token)
    feed = ControlFeed(credentials, [(ControlFeed.MCX, SECURITY_ID, ControlFeed.Ticker)], version="v2")
    transport = SimpleNamespace(connect=dial, protocol=websockets.protocol, ConnectionClosed=ConnectionClosed)

    async def observe():
        try:
            async with asyncio.timeout(timeout):
                try:
                    await feed.connect()
                    result["subscription"]["sent"] = True
                    while result["dhan_packet_code"] == UNKNOWN:
                        traded = fresh_ticker(await feed.get_instrument_data(), feed.MCX)
                        if traded is not None:
                            result["first_matching_tick_ist"] = traded.isoformat()
                            result["status"] = "matching_ticker"
                            return
                    result["status"] = "provider_disconnect"
                    try:
                        await asyncio.wait_for(feed.ws.wait_closed(), .25)
                    except TimeoutError:
                        pass
                except ConnectionClosed as exc:
                    result["status"] = "websocket_closed"
                    result["websocket_close_code"] = int(exc.rcvd.code) if exc.rcvd is not None else 1006
                    if feed.ws is not None and not result["subscription"]["sent"]:
                        # A failed SDK send can leave a disconnect packet in the receive queue.
                        try:
                            while result["dhan_packet_code"] == UNKNOWN:
                                await feed.get_instrument_data()
                        except ConnectionClosed:
                            pass
                        if result["dhan_packet_code"] == 50:
                            result["status"] = "provider_disconnect"
        except TimeoutError:
            if result["status"] == "not_started":
                result["status"] = "no_fresh_ticker" if result["subscription"]["sent"] else "connect_timeout"
        except InvalidHandshake:
            result["status"] = "handshake_rejected"
        finally:
            if connection is not None and connection.response is not None:
                result["http_status"] = connection.response.status_code
            if feed.ws is not None:
                if feed.ws.close_code is not None:
                    result["websocket_close_code"] = int(feed.ws.close_code)
                # End with a WebSocket Close. Evidence above precedes local teardown.
                await feed.ws.close()

    feed.loop.set_exception_handler(lambda *_: None)
    try:
        with patch.object(sdk, "websockets", transport), asyncio.Runner(debug=False, loop_factory=lambda: feed.loop) as runner:
            runner.run(observe())
    finally:
        asyncio.set_event_loop(None)


def run(result):
    if sys.argv[1:] != ["--market-open"]:
        return "confirm_open_market"
    if dt.datetime.now(IST).date() > EXPIRY:
        return "contract_expired"
    if not sys.stdin.isatty():
        return "interactive_terminal_required"
    if (importlib.metadata.version("dhanhq"), importlib.metadata.version("websockets")) != ("2.3.0", "17.3"):
        return "unsupported_dependency_versions"
    try:
        if not current_master_matches():
            return "contract_not_confirmed"
    except Exception:
        return "public_master_unavailable"

    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        try:
            client_id = getpass.getpass("Dhan client ID (hidden): ")
            token = getpass.getpass("Dhan access token (hidden): ")
        except (getpass.GetPassWarning, EOFError):
            return "hidden_input_unavailable"
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", client_id) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,4096}", token):
        return "invalid_credential_format"
    if dt.datetime.now(IST).date() > EXPIRY:
        return "contract_expired"
    probe(client_id, token, result)
    return result["status"]


def main():
    result = result_template()
    logging.disable(logging.CRITICAL)
    try:
        result["status"] = run(result)
    except importlib.metadata.PackageNotFoundError:
        result["status"] = "missing_dependency"
    except KeyboardInterrupt:
        result["status"] = "cancelled"
    except Exception:
        result["status"] = "probe_error"
    print(json.dumps(result))
    return 0 if result["status"] == "matching_ticker" else 1


if __name__ == "__main__":
    sys.exit(main())
