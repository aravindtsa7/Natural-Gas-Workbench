"""Export and reconcile one active MCX Natural Gas Mini option session."""

import argparse
import csv
import datetime as dt
import io
import json
import re
import sys
from decimal import Decimal, Inexact, InvalidOperation, localcontext
from email.utils import parsedate_to_datetime
from http.client import HTTPException, IncompleteRead
from pathlib import Path
from typing import NamedTuple
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

import dhan_auth
from mcx_daily import count, dmy, fixed


MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master-detailed.csv"
INTRADAY_URL = "https://api.dhan.co/v2/charts/intraday"
IST = dt.timezone(dt.timedelta(hours=5, minutes=30), "IST")
MINUTE = dt.timedelta(minutes=1)
SESSION = dt.date(2026, 12, 11)
OPEN_TIME, CLOSE_TIME = dt.time(9), dt.time(23, 55)  # MCX/TRD/550/2026
SESSION_OPEN = dt.datetime.combine(SESSION, OPEN_TIME, IST)
SESSION_CLOSE = dt.datetime.combine(SESSION, CLOSE_TIME, IST)
SYMBOL, INSTRUMENT, SEGMENT = "NATGASMINI", "OPTFUT", "MCX_COMM"
EXPIRY, STRIKE, SIDE = dt.date(2026, 12, 23), Decimal("375"), "CE"
SECURITY_ID = "586795"
JSON_NUMBER = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")
TIMESTAMP_SAMPLE = re.compile(r"[0-9EeTtZz+ :.\-]+")
LAST_UNIX_SECOND = 253402300799  # 9999-12-31 23:59:59 UTC

PRICES = ("open", "high", "low", "close")
CSV_COLUMNS = ("timestamp", "symbol", "instrument", "expiry", "side", "strike",
               *PRICES, "volume_raw", "volume_lots")
MASTER_COLUMNS = {"EXCH_ID", "SEGMENT", "SECURITY_ID", "INSTRUMENT",
                  "UNDERLYING_SYMBOL", "SYMBOL_NAME", "SM_EXPIRY_DATE",
                  "STRIKE_PRICE", "OPTION_TYPE"}
BHAVCOPY_COLUMNS = {"Date", "Instrument Name", "Symbol", "Expiry Date", "Option Type",
                    "Strike Price", "Open", "High", "Low", "Close", "Volume(Lots)"}


class SessionError(ValueError):
    pass


class DhanRequestError(SessionError):
    def __init__(self, message, *, status=None, retry_after=None, auth_code=None):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after
        self.auth_code = auth_code


def retry_delay(headers):
    value = headers.get("Retry-After") if headers else None
    if not value:
        return None
    value = value.strip()
    if re.fullmatch(r"[0-9]{1,12}", value):
        return int(value)
    try:
        retry_at = parsedate_to_datetime(value)
        if retry_at.tzinfo is not None:
            return max(0, (retry_at - dt.datetime.now(dt.timezone.utc)).total_seconds())
    except (ValueError, TypeError, OverflowError):
        pass
    return None


class Candle(NamedTuple):
    timestamp: dt.datetime
    prices: tuple[Decimal, ...]
    raw_volume: Decimal


class DailyBar(NamedTuple):
    prices: tuple[Decimal, ...]
    volume_lots: int


def read_dhan(request, limit, label, *, diagnostics=False, require_200=False):
    length = None
    try:
        handlers = (dhan_auth.NoRedirect(), ProxyHandler({})) if require_200 else (dhan_auth.NoRedirect(),)
        with build_opener(*handlers).open(request, timeout=30) as response:
            if diagnostics:
                print(f"Diagnostic HTTP status: {response.status}", file=sys.stderr)
            if require_200 and response.status != 200:
                if response.status >= 300:
                    raise DhanRequestError(f"{label} returned HTTP {response.status}.", status=response.status,
                                           retry_after=retry_delay(getattr(response, "headers", {})))
                raise SessionError(f"{label} returned HTTP {response.status}; a full HTTP 200 response is required.")
            if require_200:
                headers = getattr(response, "headers", {})
                if headers.get("Content-Range") is not None:
                    raise SessionError(f"{label} returned a partial response body.")
                length = headers.get("Content-Length")
            data = response.read(limit + 1)
    except HTTPError as exc:
        code = exc.code
        delay = retry_delay(exc.headers)
        auth_code = None
        with exc:
            if require_200 and code in (400, 403):
                try:
                    auth_code = dhan_auth.provider_auth_code(json.loads(exc.read(dhan_auth.MAX_BODY)))
                except (OSError, HTTPException, ValueError, RecursionError):
                    pass
        raise DhanRequestError(f"{label} returned HTTP {code}.", status=code, retry_after=delay,
                               auth_code=auth_code) from None
    except IncompleteRead:
        raise SessionError(f"{label} returned an incomplete response body.") from None
    except (OSError, HTTPException):
        raise DhanRequestError(f"Could not read {label} over HTTPS.") from None
    if len(data) > limit:
        raise SessionError(f"{label} exceeded the response size limit.")
    if length is not None and (not length.isascii() or not length.isdecimal() or int(length) != len(data)):
        raise SessionError(f"{label} returned an incomplete or invalid response body.")
    return data


def csv_rows(stream, columns, label):
    reader = csv.DictReader(stream, strict=True)
    headers = reader.fieldnames or []
    if not columns.issubset(headers) or len(set(headers)) != len(headers):
        raise SessionError(f"Use the expected {label} CSV format.")
    for row in reader:
        if None in row or any(row[field] is None for field in columns):
            raise SessionError(f"Malformed row in {label} CSV.")
        yield row


def resolve_security_id(stream):
    matches = []
    pinned_id_rows = 0
    for row in csv_rows(stream, MASTER_COLUMNS, "Dhan detailed instrument master"):
        if (row["EXCH_ID"], row["SEGMENT"]) != ("MCX", "M"):
            continue
        security_id = row["SECURITY_ID"]
        pinned_id_rows += security_id == SECURITY_ID
        if (row["INSTRUMENT"], row["UNDERLYING_SYMBOL"], row["SYMBOL_NAME"],
                row["SM_EXPIRY_DATE"], row["OPTION_TYPE"]) != (
                INSTRUMENT, SYMBOL, SYMBOL, EXPIRY.isoformat(), SIDE):
            continue
        if Decimal(row["STRIKE_PRICE"]) == STRIKE:
            matches.append(security_id)
    if matches != [SECURITY_ID] or pinned_id_rows != 1:
        raise SessionError("Dhan's current master did not uniquely confirm the pinned contract and security ID.")
    return matches[0]


def read_bhavcopy(stream):
    match = None
    for row in csv_rows(stream, BHAVCOPY_COLUMNS, "MCX Date Wise Bhavcopy"):
        if dmy(row["Date"]) != SESSION.isoformat():
            raise SessionError(f"The Bhavcopy must cover only the {SESSION} session.")
        if (row["Symbol"].strip(), row["Instrument Name"].strip(), row["Option Type"].strip()) != (
                SYMBOL, INSTRUMENT, SIDE):
            continue
        if dmy(row["Expiry Date"]) != EXPIRY.isoformat():
            continue
        if fixed(row["Strike Price"], True) != STRIKE * 1_000_000:
            continue
        if match is not None:
            raise SessionError("Duplicate contract/session rows in the Bhavcopy.")
        prices = tuple(Decimal(fixed(row[key.title()], True)).scaleb(-6) for key in PRICES)
        check_ohlc(prices, "MCX Bhavcopy")
        volume = count(row["Volume(Lots)"])
        if not volume:
            raise SessionError("The pinned Bhavcopy row must show positive Volume(Lots).")
        match = DailyBar(prices, volume)
    if match is None:
        raise SessionError(f"No exact {SYMBOL} {EXPIRY} {STRIKE} {SIDE} row in the Bhavcopy.")
    return match


def unique_json_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise SessionError("Dhan intraday JSON contains a duplicate field.")
    return fields


def report_diagnostics(payload, token):
    fields = payload if isinstance(payload, dict) else {}
    names = [name if token not in name and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.-]{0,63}", name)
             else "<omitted>" for name in fields]
    print(f"Diagnostic response fields: [{', '.join(names)}]", file=sys.stderr)
    for field, pattern in (("timestamp", TIMESTAMP_SAMPLE), ("volume", JSON_NUMBER)):
        data = fields.get(field)
        values = data if isinstance(data, list) else []
        types = sorted({type(value).__name__ for value in values})
        samples = []
        for value in values[:3]:
            if type(value) not in (int, Decimal, str):
                samples.append("<omitted>")
                continue
            sample = str(value)
            # Drop arbitrary text, nested data and any echoed credential.
            if len(sample) > 64 or token in sample or not pattern.fullmatch(sample):
                samples.append("<omitted>")
            else:
                samples.append(repr(value) if type(value) is str else sample)
        print(f"Diagnostic {field} element types: [{', '.join(types)}]", file=sys.stderr)
        print(f"Diagnostic raw {field} sample: [{', '.join(samples)}]", file=sys.stderr)


def intraday_date_bounds(session, *, same_ist_day=False):
    day = session.isoformat()
    if same_ist_day:
        return {"fromDate": f"{day} 00:00:00", "toDate": f"{day} 23:59:59"}
    return {"fromDate": day, "toDate": (session + dt.timedelta(days=1)).isoformat()}


def fetch_intraday(security_id, token, *, session=SESSION, diagnostics=False, same_ist_day=False):
    request = Request(INTRADAY_URL, method="POST", headers={
        "access-token": token, "Content-Type": "application/json", "Accept": "application/json",
    }, data=json.dumps({
        "securityId": security_id,
        "exchangeSegment": SEGMENT,
        "instrument": INSTRUMENT,
        "interval": "1",
        "oi": "false",
        **intraday_date_bounds(session, same_ist_day=same_ist_day),
    }).encode("ascii"))
    raw = read_dhan(request, 2_000_000, "Dhan intraday data", diagnostics=diagnostics, require_200=True)
    try:
        payload = json.loads(raw, parse_float=Decimal, object_pairs_hook=unique_json_fields)
    except SessionError:
        raise
    except (ValueError, RecursionError, InvalidOperation):
        raise SessionError("Dhan intraday data did not contain valid JSON.") from None
    if diagnostics:
        report_diagnostics(payload, token)
    return payload


def authenticated_intraday(auth, security_id, *, before_fetch=lambda: None, stopped=None, **options):
    auth_options = {"stopped": stopped} if stopped is not None else {}
    dhan_auth.check_cancelled(stopped)
    credentials = auth.get(**auth_options)
    for attempt in range(2):
        before_fetch()
        dhan_auth.check_cancelled(stopped)
        try:
            payload = fetch_intraday(security_id, credentials.token, **options)
        except DhanRequestError as exc:
            if not dhan_auth.is_auth_rejection(exc.status, exc.auth_code):
                raise
        else:
            dhan_auth.check_cancelled(stopped)
            if dhan_auth.provider_auth_code(payload) is None:
                if isinstance(payload, dict) and "timestamp" in payload:
                    auth.verified(credentials)
                return payload
        dhan_auth.check_cancelled(stopped)
        if attempt == 0:
            credentials = auth.get(rejected=credentials, **auth_options)
        else:
            auth.reject(credentials, **auth_options)
    raise dhan_auth.AuthError("Dhan rejected historical data authentication after one retry.")


def check_ohlc(prices, label):
    opening, high, low, closing = prices
    if not low <= min(opening, closing) <= max(opening, closing) <= high:
        raise SessionError(f"Inconsistent OHLC in {label}.")


def parse_unix_seconds(value):
    if type(value) is str and JSON_NUMBER.fullmatch(value):
        try:
            value = Decimal(value)
        except InvalidOperation:
            raise SessionError("Dhan timestamp has an invalid numeric representation.") from None
    if type(value) is Decimal:
        if not value.is_finite() or value != value.to_integral_value():
            raise SessionError("Dhan timestamp must represent finite, whole Unix seconds.")
    elif type(value) is not int:
        raise SessionError("Dhan timestamp must represent finite, whole Unix seconds.")
    if not 0 <= value <= LAST_UNIX_SECOND:
        raise SessionError("Dhan timestamp is outside the supported Unix seconds range. Check --diagnostics for the raw values.")
    return int(value)


def candle_time_ist(value):
    seconds = parse_unix_seconds(value)
    try:
        return dt.datetime.fromtimestamp(seconds, dt.timezone.utc).astimezone(IST)
    except (OverflowError, OSError, ValueError):
        raise SessionError("Dhan timestamp is outside the supported Unix seconds range.") from None


def normalize_intraday(payload, *, session=SESSION, security_id=SECURITY_ID, expiry=EXPIRY,
                       strike=STRIKE, side=SIDE, bounds=(SESSION_OPEN, SESSION_CLOSE),
                       allow_next_day=False, deduplicate=False, require_order=False):
    if not isinstance(payload, dict) or any(k in payload for k in ("errorCode", "errorMessage", "error")):
        raise SessionError("Dhan intraday returned an error or an unexpected response.")
    if "status" in payload and payload["status"] not in ("success", "SUCCESS"):
        raise SessionError("Dhan intraday returned an unsuccessful status.")

    # The documented response is columnar and carries no contract identifiers.
    # Check any identity fields the server does return against the verified request.
    identity = {"securityId": security_id, "security_id": security_id,
                "exchangeSegment": SEGMENT, "instrument": INSTRUMENT, "symbol": SYMBOL,
                "expiry": expiry.isoformat(), "expiryDate": expiry.isoformat(),
                "side": side, "optionType": side}
    for key, expected in identity.items():
        if key in payload and str(payload[key]) != expected:
            raise SessionError(f"Dhan intraday echoed a mismatched contract field ({key}).")
    for key in ("strike", "strikePrice"):
        if key in payload:
            try:
                matches = Decimal(str(payload[key])) == strike
            except InvalidOperation:
                matches = False
            if not matches:
                raise SessionError(f"Dhan intraday echoed a mismatched contract field ({key}).")

    columns = [payload.get(key) for key in ("timestamp", *PRICES, "volume")]
    if not all(isinstance(column, list) for column in columns) or len({len(c) for c in columns}) != 1:
        raise SessionError("Dhan intraday requires six equally sized candle arrays.")
    candles = {}
    previous = None
    for epoch, opening, high, low, closing, volume in zip(*columns):
        timestamp = candle_time_ist(epoch)
        date = timestamp.date()
        spillover = allow_next_day and date == session + dt.timedelta(days=1)
        if date != session and not spillover:
            raise SessionError(f"Dhan returned a candle outside the requested IST date ({timestamp.isoformat()}).")
        if timestamp.second or (not spillover and bounds is not None and not bounds[0] <= timestamp < bounds[1]):
            raise SessionError(f"Dhan returned a timestamp outside the MCX minute grid ({timestamp.isoformat()}).")
        if require_order and previous is not None and timestamp < previous:
            raise SessionError("Dhan intraday timestamps are out of order.")
        previous = timestamp
        prices = (opening, high, low, closing)
        if any(type(p) not in (int, Decimal) or not Decimal(p).is_finite() or p < 0 for p in prices):
            raise SessionError("Dhan candle prices must be finite non-negative numbers.")
        prices = tuple(map(Decimal, prices))
        check_ohlc(prices, "Dhan candle")
        if type(volume) not in (int, Decimal):
            raise SessionError("Dhan candle volume must be a finite non-negative number.")
        raw_volume = Decimal(volume)
        if not raw_volume.is_finite() or raw_volume < 0:
            raise SessionError("Dhan candle volume must be a finite non-negative number.")
        candle = Candle(timestamp, prices, raw_volume)
        if timestamp in candles and (not deduplicate or candles[timestamp] != candle):
            raise SessionError(f"Duplicate or conflicting Dhan timestamp ({timestamp.isoformat()}).")
        candles[timestamp] = candle
    return [candles[key] for key in sorted(candles) if key.date() == session]


def missing_ranges(candles):
    observed = {candle.timestamp for candle in candles}
    ranges = []
    minute = SESSION_OPEN
    while minute < SESSION_CLOSE:
        if minute not in observed:
            if ranges and ranges[-1][1] + MINUTE == minute:
                ranges[-1] = (ranges[-1][0], minute)
            else:
                ranges.append((minute, minute))
        minute += MINUTE
    return ranges


def sum_raw_volume(candles):
    volumes = [c.raw_volume for c in candles if c.raw_volume]
    if not volumes:
        return Decimal(0)
    least_place = min(volume.as_tuple().exponent for volume in volumes)
    greatest_place = max(volume.adjusted() for volume in volumes)
    carry_digits = len(str(len(volumes)))
    # Preserve every decimal place and leave room for carries across the entire sum.
    with localcontext() as context:
        context.prec = greatest_place - least_place + carry_digits + 1
        context.Emax = max(context.Emax, greatest_place + carry_digits)
        context.Emin = min(context.Emin, least_place)
        context.traps[Inexact] = True
        return sum(volumes[1:], volumes[0])


def report(candles, bhavcopy):
    expected = (SESSION_CLOSE - SESSION_OPEN) // MINUTE
    print(f"MCX session {SESSION} 09:00-23:55 IST | {len(candles)}/{expected} minute starts returned")
    print(f"Absent minutes: {expected - len(candles)}")
    for first, last in missing_ranges(candles):
        detail = first.isoformat()
        if last != first:
            detail += f" to {last.isoformat()} (inclusive)"
        print(f"  {detail}")
    if not candles:
        print("UNVERIFIED | Dhan returned no candles; no CSV written.")
        return

    prices = (candles[0].prices[0], max(c.prices[1] for c in candles),
              min(c.prices[2] for c in candles), candles[-1].prices[3])
    print(f"OHLC comparison: {'MATCH' if prices == bhavcopy.prices else 'MISMATCH'}")
    for field, dhan, mcx in zip(PRICES, prices, bhavcopy.prices):
        status = "MATCH" if dhan == mcx else "MISMATCH"
        print(f"{field}: {status} | Dhan {dhan} | MCX {mcx} | difference {dhan - mcx:+}")
    raw_total = sum_raw_volume(candles)
    print(f"Volume comparison: UNVERIFIED | Dhan raw total {raw_total} (unit unknown) | MCX {bhavcopy.volume_lots} lots")
    print("UNVERIFIED | The Dhan volume unit has not been independently established.")
    print("An aggregate match cannot establish executable prices or tick coverage.")


def write_csv(path, candles):
    output = path.open("x", encoding="utf-8", newline="")
    try:
        with output:
            writer = csv.writer(output)
            writer.writerow(CSV_COLUMNS)
            for candle in candles:
                # Dhan's MCX option volume unit is unconfirmed, so the lots field is empty.
                writer.writerow((candle.timestamp.isoformat(), SYMBOL, INSTRUMENT, EXPIRY, SIDE, STRIKE,
                                 *candle.prices, candle.raw_volume, None))
    except (OSError, csv.Error, KeyboardInterrupt):
        path.unlink(missing_ok=True)
        raise


def check_sample_window(now):
    if now < SESSION_CLOSE or now >= dt.datetime.combine(EXPIRY, CLOSE_TIME, IST):
        raise SessionError("This sample requires a completed session and a still-active option.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bhavcopy", type=Path, required=True, help="official MCX Date Wise CSV for 11 Dec 2026")
    parser.add_argument("--output", type=Path,
                        default=Path("NATGASMINI_2026-12-23_375CE_2026-12-11_1min.csv"),
                        help="new CSV path (existing files are preserved)")
    parser.add_argument("--diagnostics", action="store_true",
                        help="show intraday HTTP status, response fields, and limited timestamp and volume samples")
    args = parser.parse_args(argv)
    try:
        check_sample_window(dt.datetime.now(IST))
        if args.bhavcopy.suffix.lower() != ".csv" or args.output.suffix.lower() != ".csv":
            raise SessionError("Both the Bhavcopy and output paths must have a .csv extension.")
        if args.output.exists() or args.output.is_symlink():
            raise SessionError("The output file already exists. Choose a new CSV path.")
        if not args.output.parent.is_dir():
            raise SessionError("The output directory does not exist.")
        with args.bhavcopy.open(encoding="utf-8-sig", newline="") as stream:
            bhavcopy = read_bhavcopy(stream)
        master = read_dhan(Request(MASTER_URL), 100_000_000, "Dhan detailed instrument master")
        with io.TextIOWrapper(io.BytesIO(master), encoding="utf-8-sig", newline="") as stream:
            security_id = resolve_security_id(stream)
        print(f"{SEGMENT} {SYMBOL} {INSTRUMENT} {EXPIRY} {STRIKE} {SIDE} | security ID {security_id}", flush=True)
        payload = authenticated_intraday(dhan_auth.DhanAuth.from_env(), security_id, diagnostics=args.diagnostics)
        candles = normalize_intraday(payload)
        if candles:
            write_csv(args.output, candles)
            print(f"CSV written to {args.output.resolve()}")
        report(candles, bhavcopy)
        return 2
    except (SessionError, dhan_auth.AuthError) as exc:
        print(f"UNVERIFIED | {exc}", file=sys.stderr)
    except (csv.Error, UnicodeError, InvalidOperation, ValueError):
        print("UNVERIFIED | Invalid data in the instrument master or Bhavcopy CSV.", file=sys.stderr)
    except OSError as exc:
        print(f"UNVERIFIED | Could not open, read, or write a CSV file (OS error {exc.errno}).", file=sys.stderr)
    except KeyboardInterrupt:
        print("UNVERIFIED | Cancelled.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
