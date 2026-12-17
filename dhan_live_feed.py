"""DhanHQ v2 MCX WebSocket ticker and read-only REST quote transports."""

import datetime as dt
import json
import logging
import math
import socket
import ssl
import struct
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from decimal import Decimal
from urllib.parse import urlencode

import dhan_auth
import dhan_chart
import dhan_rest_quote as rest_quote
from mcx_option_session import EXPIRY, IST, SECURITY_ID, SIDE, STRIKE


HOST = "api-feed.dhan.co"
SEGMENT = "MCX_COMM"
MCX = 5
WEBSOCKET = "websocket"
REST_QUOTE = "rest_quote"
REST_CONTRACT = dhan_chart.Contract(SECURITY_ID, EXPIRY.isoformat(), str(STRIKE), SIDE)
QUOTE_INTERVAL = 1.0
TICKER = struct.Struct("<BHBIfI")
HEADER = struct.Struct("<BHBI")
DISCONNECT_PACKET = struct.Struct("<BHBIH")
# The v2 feed guide links the disconnect payload to the Annexure's Data API errors.
DISCONNECT = {
    800: "Dhan reported an internal data service error.",
    804: "Dhan reported that the instrument limit was exceeded.",
    805: "Dhan feed request or connection limit reached.",
    806: "Dhan Data API entitlement is unavailable.",
    807: "Dhan access token expired.",
    808: "Dhan rejected authentication for the client ID or access token.",
    809: "Dhan reported an invalid access token.",
    810: "Dhan reported an invalid client ID.",
    811: "Dhan reported an invalid expiry date.",
    812: "Dhan reported an invalid date format.",
    813: "Dhan reported an invalid security ID.",
    814: "Dhan reported an invalid request.",
}
DISABLED_LOGGER = logging.Logger("workbench.dhan.live.disabled")
DISABLED_LOGGER.disabled = True


class FeedError(Exception):
    def __init__(self, reason, *, retry=False, stage=None, category=None, http_status=None,
                 close_code=None, dhan_packet_code=None, dhan_reason_code=None, error_code=None, retry_after=None):
        super().__init__(reason)
        self.retry = retry
        self.stage = stage
        self.category = category
        self.http_status = http_status
        self.close_code = close_code
        self.dhan_packet_code = dhan_packet_code
        self.dhan_reason_code = dhan_reason_code
        self.error_code = error_code
        self.retry_after = retry_after

    @property
    def auth_rejected(self):
        return dhan_auth.is_auth_rejection(self.http_status, self.error_code or self.dhan_reason_code)

    def diagnostics(self):
        # Only local categories and validated protocol codes enter the audit.
        if self.stage == "quote_poll":
            return {"stage": self.stage, "category": self.category, "http_status": self.http_status or "unknown",
                    "dhan_error_code": self.error_code or "unknown"}
        return {"stage": self.stage, "category": self.category,
                "http_status": self.http_status or "unknown", "websocket_close_code": self.close_code or "unknown",
                "dhan_packet_code": self.dhan_packet_code or "unknown", "dhan_reason_code": self.dhan_reason_code or "unknown"}


@dataclass(frozen=True)
class Tick:
    security_id: str
    segment: int
    traded_at: dt.datetime
    price: Decimal


class QuotePoll:
    def __init__(self):
        self.ready_at = 0.0

    def poll(self, contract, client_id, token, monotonic):
        try:
            response = rest_quote.fetch_quote(contract.security_id, client_id, token)
        finally:
            # Space each new request from completion of the previous attempt, including failures.
            self.ready_at = monotonic() + QUOTE_INTERVAL
        status, code = response.http_status, response.error_code
        if response.quote is None:
            if dhan_auth.is_auth_rejection(status, code):
                category, reason, retry = "http_authentication", "Dhan rejected quote authentication.", False
            elif status == 403 or code in ("DH-902", "806"):
                category, reason, retry = "http_access_denied", "Dhan denied quote access.", False
            elif status == 429 or code in ("DH-904", "805"):
                category, reason, retry = "http_rate_limit", "Dhan rate limited quote polling.", True
            elif status is None or 500 <= status <= 599 or code in ("DH-908", "DH-909", "800"):
                category, reason, retry = "quote_unavailable", "The Dhan quote service was unavailable.", True
            else:
                category, reason, retry = "quote_rejected", "Dhan returned no usable quote for the exact contract.", False
            raise FeedError(reason, retry=retry, stage="quote_poll", category=category, http_status=status,
                            error_code=code, retry_after=response.retry_after)
        quote = response.quote
        tick = (Tick(contract.security_id, MCX, quote.traded_at, quote.last_price)
                if quote.traded_at is not None and quote.last_price is not None else None)
        return tick, quote.spread


def subscription(contract):
    return {"RequestCode": 15, "InstrumentCount": 1,
            "InstrumentList": [{"ExchangeSegment": SEGMENT, "SecurityId": contract.security_id}]}


def provider_disconnect(message):
    if not isinstance(message, bytes) or message[:1] != b"\x32":  # Dhan response code 50
        return None
    if len(message) != DISCONNECT_PACKET.size:
        return FeedError("Malformed Dhan disconnect packet. Provider reason unknown.", stage="decode",
                         category="malformed_packet", dhan_packet_code=50)
    reason = DISCONNECT_PACKET.unpack(message)[-1]
    return FeedError(DISCONNECT.get(reason, "Dhan disconnected the feed. Provider reason unknown."),
                     retry=reason == 800 or reason not in DISCONNECT, stage="receive", category="provider_disconnect",
                     dhan_packet_code=50, dhan_reason_code=reason if reason in DISCONNECT else None)


def _decode_packet(message, contract, code, segment, key):
    if code == 7 and len(message) == HEADER.size:  # Market status provides no trade timestamp.
        return None
    if code not in (2, 6, 7):
        raise FeedError("Unexpected Dhan ticker packet type.", stage="decode", category="unexpected_packet")
    if code == 7 or len(message) != TICKER.size:
        raise FeedError("Unexpected Dhan ticker packet layout.", stage="decode", category="malformed_packet")
    if segment != MCX or str(key) != contract.security_id:
        raise FeedError("Dhan feed segment or security ID does not match the frozen option.", stage="decode",
                        category="contract_mismatch")
    if code == 6:
        return None  # Previous close is not a new observation.
    _, _, _, _, price, timestamp = TICKER.unpack(message)
    if not math.isfinite(price) or not 0 < price < 1_000_000_000 or not timestamp:
        raise FeedError("Dhan ticker contains an invalid last trade price or time.", stage="decode", category="invalid_ticker")
    return Tick(str(key), segment, dt.datetime.fromtimestamp(timestamp, IST), Decimal.from_float(price))


def decode_message(message, contract):
    """Validate all packets in one WebSocket message before handing any to the caller."""
    failure = provider_disconnect(message)
    if failure is not None:
        raise failure
    if not isinstance(message, bytes):
        raise FeedError("Unexpected Dhan market-data frame.", stage="decode", category="unexpected_frame")
    packets = []
    offset = 0
    while True:
        remaining = len(message) - offset
        if remaining < HEADER.size:
            raise FeedError("Truncated Dhan market-data frame.", stage="decode", category="malformed_packet")
        code, size, segment, key = HEADER.unpack_from(message, offset)
        if not HEADER.size <= size <= remaining:
            raise FeedError("Invalid Dhan packet length in WebSocket message.", stage="decode", category="malformed_packet")
        if code == 50:
            raise FeedError("Unexpected bundled Dhan disconnect packet.", stage="decode",
                            category="malformed_packet", dhan_packet_code=50)
        end = offset + size
        packets.append((code, _decode_packet(message[offset:end], contract, code, segment, key)))
        if end == len(message):
            return packets
        offset = end


def decode(message, contract):
    packets = decode_message(message, contract)
    if len(packets) != 1:
        raise FeedError("Unexpected Dhan ticker packet layout.", stage="decode", category="malformed_packet")
    return packets[0][1]


def websocket_client():
    try:
        import websockets
        from websockets.sync.client import connect
        version = tuple(map(int, websockets.__version__.split(".")[:2]))
    except (ImportError, ValueError):
        return None
    return connect if (17, 3) <= version < (18, 0) else None


def http_status(response):
    code = getattr(response, "status_code", None)
    return code if type(code) is int and 100 <= code <= 599 else None


@contextmanager
def connect_dhan(client_id, token):
    connect = websocket_client()
    if connect is None:
        raise FeedError("Dhan feed unavailable. Install the supported websockets dependency.",
                        stage="handshake", category="client_unavailable")
    # v2 requires query authentication. Keep this URI inside the server transport.
    uri = f"wss://{HOST}/?" + urlencode({"version": "2", "token": token, "clientId": client_id, "authType": "2"})
    from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidURI
    from websockets.sync.client import ClientConnection

    connection = None

    def client(*args, **kwargs):
        nonlocal connection
        connection = ClientConnection(*args, **kwargs)
        return connection

    with ExitStack() as stack:
        stage = "tls_setup"
        try:
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            tls.load_default_certs()
            stage = "tcp_connect"
            # A preconnected socket prevents redirect following in the supported sync client.
            raw = stack.enter_context(socket.create_connection((HOST, 443), timeout=5))
            stage = "handshake"
            # The library also answers Dhan's server pings automatically.
            ws = stack.enter_context(connect(uri, sock=raw, ssl=tls, proxy=None, logger=DISABLED_LOGGER, compression=None,
                                             open_timeout=5, close_timeout=1, ping_interval=10, ping_timeout=15,
                                             max_size=2048, legacy=False, create_connection=client))
        except (InvalidHandshake, InvalidURI, ValueError, ConnectionClosed, OSError) as exc:
            # websockets can replace InvalidStatus with a redirect error containing a URL.
            code = http_status(getattr(connection, "response", None)) or http_status(getattr(exc, "response", None))
            if code is not None and code != 101:
                reason, category = {
                    401: ("Dhan rejected feed authentication.", "http_authentication"),
                    403: ("Dhan denied market-data access.", "http_access_denied"),
                    429: ("Dhan rate limited feed access.", "http_rate_limit"),
                }.get(code, ("Dhan market-data handshake was rejected. Provider reason unknown.", "http_rejected"))
                raise FeedError(reason, retry=500 <= code <= 599, stage="handshake", category=category,
                                http_status=code) from None
            if isinstance(exc, ssl.SSLError) or stage == "tls_setup":
                raise FeedError("Dhan feed TLS could not be verified.", stage="tls", category="tls_error") from None
            if isinstance(exc, (OSError, ConnectionClosed)):
                category = "timeout" if isinstance(exc, TimeoutError) else "network_error"
                raise FeedError("Dhan connection interrupted. Provider reason unknown.", retry=True, stage=stage,
                                category=category, http_status=code) from None
            raise FeedError("Dhan WebSocket handshake could not be verified. Provider reason unknown.",
                            stage="handshake", category="invalid_handshake", http_status=code) from None
        yield ws


def buffered_disconnect(ws):
    from websockets.exceptions import ConnectionClosed

    # send() can fail once a Close arrives even though recv() still has queued data.
    malformed = None
    while True:
        try:
            message = ws.recv(timeout=0)
        except (ConnectionClosed, OSError):
            return malformed
        failure = provider_disconnect(message)
        if failure is not None:
            if failure.category == "provider_disconnect":
                return failure
            malformed = failure


class Feed:
    def __init__(self, connector=connect_dhan, lookup=dhan_chart.active_contracts, available=None):
        self.connector = connector
        self.lookup = lookup
        self.available = available or (lambda: websocket_client() is not None)

    def resolve(self, contract, today):
        try:
            matches = self.lookup(today)
        except dhan_chart.ChartError:
            raise FeedError("Dhan's official instrument master is unavailable.") from None
        if matches.count(contract) != 1:
            raise FeedError("The official Dhan master does not uniquely match this active NATGASMINI option.")

    @contextmanager
    def connect(self, contract, client_id, token):
        from websockets.exceptions import ConnectionClosed

        with self.connector(client_id, token) as ws:
            status = http_status(getattr(ws, "response", None))
            stage = "subscribe"
            try:
                ws.send(json.dumps(subscription(contract)))
                stage = "receive"
                yield ws
            except ConnectionClosed as exc:
                # rcvd is the peer's Close frame. 1006 is the RFC status when none arrived.
                code = int(exc.rcvd.code) if exc.rcvd is not None else 1006
                failure = buffered_disconnect(ws) if stage == "subscribe" else None
                if failure is None:
                    failure = FeedError("WebSocket closed. Provider reason unknown.", retry=code != 1008,
                                        category="policy_violation" if code == 1008 else "websocket_closed")
                # A policy close stays terminal even if Dhan's code was unrecognized.
                failure.retry = failure.retry and code != 1008
                failure.stage, failure.http_status, failure.close_code = stage, status, code
                raise failure from None
            except OSError:
                raise FeedError("Dhan market-data connection interrupted. Provider reason unknown.", retry=True,
                                stage=stage, category="network_error", http_status=status) from None
            except FeedError as failure:
                if failure.stage is not None:
                    failure.http_status = status
                    if failure.category == "provider_disconnect":
                        # Give the provider a brief chance to send its Close before we initiate our own.
                        wait_closed = getattr(ws, "wait_closed", None)
                        if wait_closed is not None:
                            wait_closed(timeout=.25)
                    failure.close_code = getattr(ws, "close_code", None)
                    if failure.close_code == 1008:
                        failure.retry = False
                raise
