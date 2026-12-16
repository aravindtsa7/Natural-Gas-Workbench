"""Read-only Dhan v2 full quote request and normalized response."""

import datetime as dt
import json
import re
import ssl
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener


URL = "https://api.dhan.co/v2/marketfeed/quote"
SEGMENT = "MCX_COMM"
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
ERROR_CODES = {f"DH-{code}" for code in range(901, 911)} | {str(code) for code in (800, *range(804, 815))}
MAX_BODY = 64 * 1024


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@dataclass(frozen=True)
class Quote:
    last_price: Decimal | None
    traded_at: dt.datetime | None
    ohlc_present: bool
    bid: Decimal | None
    ask: Decimal | None

    @property
    def spread(self):
        return str(self.ask - self.bid) if self.ask is not None and self.bid is not None and self.ask >= self.bid else None


@dataclass(frozen=True)
class Reply:
    http_status: int | None = None
    response_status: str | None = None
    error_code: str | None = None
    quote: Quote | None = None
    retry_after: float | None = None


def object_only(value):
    return value if isinstance(value, dict) else {}


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON field.")
    return result


def price(value, *, zero=False):
    if type(value) not in (int, Decimal):
        return None
    value = Decimal(value)
    if value.is_finite() and 0 <= value < 1_000_000_000 and (value or zero):
        return value if value >= Decimal("0.000000000001") or not value else None
    return None


def trade_time(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2}", value):
        return None
    try:
        return dt.datetime.strptime(value, "%d/%m/%Y %H:%M:%S").replace(tzinfo=IST)
    except ValueError:
        return None


def top_price(depth, side):
    levels = depth.get(side)
    return price(object_only(levels[0]).get("price")) if isinstance(levels, list) and levels else None


def parse_reply(http_status, body, key, retry_after=None):
    try:
        data = object_only(json.loads(body, parse_float=Decimal, object_pairs_hook=unique_object)) if len(body) <= MAX_BODY else {}
    except (ValueError, InvalidOperation, RecursionError):
        data = {}
    status = data.get("status")
    status = status if status in ("success", "failure", "failed", "error") else None
    payload = object_only(data.get("data"))
    code = data.get("errorCode", data.get("error_code", payload.get("errorCode")))
    code = str(code) if type(code) in (str, int) else None
    if code not in ERROR_CODES:
        code = next((candidate for candidate in sorted(ERROR_CODES) if candidate in payload), None)
    raw_quote = object_only(object_only(payload.get(SEGMENT)).get(key))
    quote = None
    if http_status == 200 and status == "success" and code is None and raw_quote:
        ohlc, depth = object_only(raw_quote.get("ohlc")), object_only(raw_quote.get("depth"))
        quote = Quote(price(raw_quote.get("last_price")), trade_time(raw_quote.get("last_trade_time")),
                      all(price(ohlc.get(field), zero=True) is not None for field in ("open", "high", "low", "close")),
                      top_price(depth, "buy"), top_price(depth, "sell"))
    return Reply(http_status, status, code, quote, retry_after)


def retry_delay(value):
    if not value:
        return None
    if re.fullmatch(r"[0-9]{1,12}", value):
        return float(value)
    try:
        retry_at = parsedate_to_datetime(value)
        if retry_at.tzinfo is not None:
            return max(0.0, (retry_at - dt.datetime.now(dt.timezone.utc)).total_seconds())
    except (ValueError, OverflowError):
        pass
    return None


def fetch_quote(key, client_id, token):
    request = Request(URL, data=json.dumps({SEGMENT: [int(key)]}).encode("ascii"), method="POST",
                      headers={"Content-Type": "application/json", "Accept": "application/json",
                               "client-id": client_id, "access-token": token})
    status, retry_after = None, None
    try:
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        tls.load_default_certs()
        opener = build_opener(NoRedirect(), ProxyHandler({}), HTTPSHandler(context=tls))
        try:
            response = opener.open(request, timeout=3)
        except HTTPError as exc:
            response = exc  # Keep only the status and any allowlisted API code.
        with response:
            status = response.code
            retry_after = retry_delay(response.headers.get("Retry-After"))
            return parse_reply(status, response.read(MAX_BODY + 1), key, retry_after)
    except (OSError, HTTPException, ValueError):
        return Reply(http_status=status, retry_after=retry_after)
