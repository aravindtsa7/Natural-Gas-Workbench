"""Exact-contract Dhan minute snapshots for the local chart."""

import csv
import datetime as dt
import io
import json
import math
import re
import sqlite3
import threading
import time
from collections import Counter
from contextlib import closing
from decimal import Decimal, InvalidOperation
from typing import NamedTuple
from urllib.request import Request

import mcx_option_session as dhan
import dhan_auth


SOURCE = "Dhan"
CONTRACT_FIELDS = {"security_id", "expiry", "strike", "side"}
MAX_BATCH_DATES = 5


class ChartError(ValueError):
    def __init__(self, message, status=400, *, outcome="invalid", stop_batch=False):
        super().__init__(message)
        self.status = status
        self.outcome = outcome
        self.stop_batch = stop_batch


class FetchPacer:
    """Share a request budget across charts and live research in this process."""

    def __init__(self):
        self.lock = threading.RLock()
        self.next_fetch = 0
        self.limited_until = 0
        self.day = None
        self.requests = 0

    def check_cooldown(self):
        with self.lock:
            now = time.monotonic()
            if now < self.limited_until:
                seconds = math.ceil(self.limited_until - now)
                raise ChartError(f"Dhan requested a rate-limit wait. Try again in {seconds} seconds.", 429,
                                 outcome="request_failed", stop_batch=True)
            day = today_ist()
            if day != self.day:
                self.day, self.requests = day, 0
            if self.requests >= 100_000:
                raise ChartError("The local Dhan Data API daily request budget is exhausted.", 429,
                                 outcome="request_failed", stop_batch=True)

    def before_fetch(self):
        with self.lock:
            self.check_cooldown()
            now = time.monotonic()
            if now < self.next_fetch:
                time.sleep(self.next_fetch - now)
            self.requests += 1
            self.next_fetch = time.monotonic() + 0.25  # 4 starts/sec, below Dhan's 5 Data API requests/sec.

    def defer(self, seconds):
        with self.lock:
            self.limited_until = max(self.limited_until, time.monotonic() + max(1, seconds if seconds is not None else 5))


class Contract(NamedTuple):
    security_id: str
    expiry: str
    strike: str
    side: str

    def details(self):
        return {**self._asdict(), "symbol": dhan.SYMBOL, "instrument": dhan.INSTRUMENT}


def init(db):
    db.executescript("""
    create table if not exists dhan_minute_sessions (
        id integer primary key,
        source text not null,
        symbol text not null,
        instrument text not null,
        security_id text not null,
        expiry text not null,
        strike text not null,
        side text not null,
        session text not null,
        candle_count integer not null check(candle_count > 0),
        unique(source, security_id, session),
        unique(source, symbol, instrument, expiry, strike, side, session)
    );
    create table if not exists dhan_minute_bars (
        session_id integer not null references dhan_minute_sessions(id),
        timestamp text not null,
        open text not null,
        high text not null,
        low text not null,
        close text not null,
        volume_raw text not null,
        volume_lots integer check(volume_lots is null),
        primary key(session_id, timestamp)
    );
    """)


def today_ist():
    return dt.datetime.now(dhan.IST).date()


def read_request(raw):
    payload = json.loads(raw.decode("utf-8"), object_pairs_hook=dhan.unique_json_fields)
    if not isinstance(payload, dict):
        raise ValueError("Expected a JSON object.")
    return payload


def iso_date(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ChartError("Use a date in YYYY-MM-DD format.")
    try:
        return dt.date.fromisoformat(value)
    except ValueError:
        raise ChartError("Choose a valid calendar date.") from None


def contract_from_fields(values):
    security_id, expiry, strike, side = (values[k] for k in ("security_id", "expiry", "strike", "side"))
    if not isinstance(security_id, str) or not re.fullmatch(r"[1-9][0-9]{0,11}", security_id):
        raise ChartError("Choose a valid Dhan security ID.")
    iso_date(expiry)
    if not isinstance(strike, str) or not re.fullmatch(r"[0-9]{1,9}(?:\.[0-9]{1,6})?", strike):
        raise ChartError("Choose a valid option strike.")
    amount = Decimal(strike)
    if amount <= 0 or side not in ("CE", "PE"):
        raise ChartError("Choose a positive strike and CE or PE.")
    return Contract(security_id, expiry, format(amount.normalize(), "f"), side)


def _active_contract_rows(today, extra_columns=()):
    try:
        raw = dhan.read_dhan(Request(dhan.MASTER_URL), 100_000_000,
                             "Dhan detailed instrument master", require_200=True)
        candidates, id_count = [], Counter()
        with io.TextIOWrapper(io.BytesIO(raw), encoding="utf-8-sig", newline="") as stream:
            for row in dhan.csv_rows(stream, dhan.MASTER_COLUMNS.union(extra_columns), "Dhan detailed instrument master"):
                if (row["EXCH_ID"], row["SEGMENT"]) != ("MCX", "M"):
                    continue
                id_count[row["SECURITY_ID"]] += 1
                if (row["INSTRUMENT"], row["UNDERLYING_SYMBOL"], row["SYMBOL_NAME"]) != (
                        dhan.INSTRUMENT, dhan.SYMBOL, dhan.SYMBOL):
                    continue
                contract = contract_from_fields(dict(security_id=row["SECURITY_ID"],
                    expiry=row["SM_EXPIRY_DATE"], strike=row["STRIKE_PRICE"], side=row["OPTION_TYPE"]))
                if iso_date(contract.expiry) >= today:
                    candidates.append((contract, {name: row[name] for name in extra_columns}))
    except dhan.DhanRequestError as exc:
        raise ChartError(str(exc), 502, outcome="request_failed", stop_batch=True) from None
    except dhan.SessionError as exc:
        raise ChartError(str(exc), 502) from None
    except (ValueError, InvalidOperation, csv.Error):
        raise ChartError("Dhan returned an invalid instrument master.", 502) from None
    terms_count = Counter(contract[1:] for contract, _ in candidates)
    return [(contract, row) for contract, row in candidates
            if id_count[contract.security_id] == 1 and terms_count[contract[1:]] == 1]


def active_contracts(today):
    return sorted((contract for contract, _ in _active_contract_rows(today)),
                  key=lambda c: (c.expiry, Decimal(c.strike), c.side))


def tick_metadata(raw_paise):
    # The detailed master publishes this field in paise, e.g. 5.0000 for ₹0.05.
    if not isinstance(raw_paise, str) or not re.fullmatch(r"[0-9]{1,9}(?:\.0{1,8})?", raw_paise):
        raise ChartError("The exact contract's Dhan tick size must be a positive whole number of paise.")
    paise = Decimal(raw_paise)
    if paise <= 0:
        raise ChartError("The exact contract's Dhan tick size must be positive.")
    return {"source": dhan.MASTER_URL, "raw_paise": raw_paise,
            "price_increment": format((paise / 100).normalize(), "f")}


def verified_tick_metadata(contract, today):
    for candidate, row in _active_contract_rows(today, ("TICK_SIZE",)):
        if candidate == contract:
            return tick_metadata(row["TICK_SIZE"])
    raise ChartError("The Dhan master did not uniquely verify tick metadata for the exact active option.")


def catalog():
    today = today_ist()
    return {"contracts": [contract.details() for contract in active_contracts(today)],
            "latest_date": (today - dt.timedelta(days=1)).isoformat()}


SESSION_COLUMNS = "id, security_id, expiry, strike, side, session, candle_count"
SAVED_FILTER = "source=? and symbol=? and instrument=?"
SAVED_SOURCE = (SOURCE, dhan.SYMBOL, dhan.INSTRUMENT)


def list_saved(store):
    with closing(store.db()) as db:
        rows = db.execute(f"select {SESSION_COLUMNS} from dhan_minute_sessions where {SAVED_FILTER} "
                          "order by session desc, id desc", SAVED_SOURCE).fetchall()
    return {"sessions": [session_details(row) for row in rows]}


def saved_coverage(store):
    with closing(store.db()) as db, db:
        db.execute("begin")
        records = db.execute(f"select {SESSION_COLUMNS} from dhan_minute_sessions where {SAVED_FILTER} "
                             "order by session desc,id desc", SAVED_SOURCE).fetchall()
        timestamps = {row[0]: [] for row in records}
        for key, ts in db.execute("select b.session_id,b.timestamp from dhan_minute_bars b "
                                  "join dhan_minute_sessions s on s.id=b.session_id "
                                  "where s.source=? and s.symbol=? and s.instrument=? "
                                  "order by b.session_id,b.timestamp", SAVED_SOURCE):
            timestamps[key].append(ts)
    sessions = []
    for record in records:
        values = timestamps[record[0]]
        try:
            if len(values) != record[-1]:
                raise ValueError("Inconsistent snapshot count")
            coverage = observed_coverage([dt.datetime.fromisoformat(value) for value in values])
        except (ValueError, TypeError, IndexError):
            coverage = None
        sessions.append({**session_details(record), "coverage": coverage})
    return {"sessions": sessions, "latest_date": (today_ist() - dt.timedelta(days=1)).isoformat()}


def session_details(record):
    key, security_id, expiry, strike, side, session, candle_count = record
    return {"id": key, "contract": Contract(security_id, expiry, strike, side).details(),
            "session": session, "candle_count": candle_count}


def existing_record(db, contract, session):
    rows = db.execute(f"select {SESSION_COLUMNS}, symbol, instrument from dhan_minute_sessions where source=? and session=? "
                      "and (security_id=? or (symbol=? and instrument=? and expiry=? and strike=? and side=?))",
                      (SOURCE, session, contract.security_id, dhan.SYMBOL, dhan.INSTRUMENT,
                       contract.expiry, contract.strike, contract.side)).fetchall()
    if rows and (len(rows) != 1 or rows[0][1:5] != tuple(contract) or rows[0][7:] != SAVED_SOURCE[1:]):
        raise ChartError("Saved Dhan session conflicts with this exact contract. Existing data was preserved.", 409)
    return rows[0][:7] if rows else None


def read_rows(db, record, *, require_count=True):
    rows = db.execute("select timestamp, open, high, low, close, volume_raw from dhan_minute_bars "
                      "where session_id=? order by timestamp", (record[0],)).fetchall()
    if require_count and len(rows) != record[-1]:
        raise ChartError("The saved Dhan snapshot has an inconsistent candle count.", 409)
    return rows


def observed_coverage(timestamps):
    gaps = []
    for before, after in zip(timestamps, timestamps[1:]):
        minutes = (after - before) // dhan.MINUTE - 1
        if minutes > 0:
            gaps.append({"from": (before + dhan.MINUTE).isoformat(),
                         "to": (after - dhan.MINUTE).isoformat(), "minutes": minutes})
    return {"first": timestamps[0].isoformat(), "last": timestamps[-1].isoformat(), "gaps": gaps,
            "full_session_verified": False, "absent_between": sum(gap["minutes"] for gap in gaps)}


def chart_response(record, rows, *, cached):
    candles = [dhan.Candle(dt.datetime.fromisoformat(ts), tuple(map(Decimal, prices)), Decimal(raw))
               for ts, *prices, raw in rows]
    first, last = candles[0], candles[-1]
    return {**session_details(record), "source": SOURCE, "interval_minutes": 1, "cached": cached,
            "coverage": observed_coverage([c.timestamp for c in candles]),
            "summary": {"open": str(first.prices[0]), "high": str(max(c.prices[1] for c in candles)),
                        "low": str(min(c.prices[2] for c in candles)), "final_close": str(last.prices[3]),
                        "volume_raw": str(dhan.sum_raw_volume(candles)), "volume_lots": None},
            "bars": rows}


def view_saved(store, key):
    if type(key) is not int or not 0 < key < 2**63:
        raise ChartError("Choose a saved Dhan session.")
    with closing(store.db()) as db:
        record = db.execute(f"select {SESSION_COLUMNS} from dhan_minute_sessions where {SAVED_FILTER} and id=?",
                            (*SAVED_SOURCE, key)).fetchone()
        if record is None:
            raise ChartError("This Dhan session is not saved.", 404)
        rows = read_rows(db, record)
    return chart_response(record, rows, cached=True)


def validate_dates(contract, dates, today):
    expiry = iso_date(contract.expiry)
    if expiry < today:
        raise ChartError("This option has expired. Previously saved charts can still be opened.")
    if dates[-1] >= today:
        raise ChartError("Choose a completed IST date. Today's session is available here from the next IST date.")
    if dates[-1] > expiry:
        raise ChartError("The requested date is after the option expiry.")


def cached_chart(store, contract, session):
    with closing(store.db()) as db:
        record = existing_record(db, contract, session.isoformat())
        if record is not None:
            return chart_response(record, read_rows(db, record), cached=True)


def verify_lookup(contract, today):
    if contract not in active_contracts(today):
        raise ChartError("The current Dhan master does not uniquely match this active NATGASMINI option.")


def response_date_summary(payload):
    values = payload.get("timestamp") if isinstance(payload, dict) else None
    if not isinstance(values, list):
        return {}
    decoded = []
    for value in values:
        try:
            decoded.append(dhan.candle_time_ist(value))
        except dhan.SessionError:
            # Validation still sees the original value and rejects it.
            continue
    return {"first_ist": min(decoded).isoformat() if decoded else None,
            "last_ist": max(decoded).isoformat() if decoded else None,
            "date_counts": dict(sorted(Counter(ts.date().isoformat() for ts in decoded).items()))}


class IntradayBatch(NamedTuple):
    candles: list[dhan.Candle]
    requested_at: dt.datetime
    date_only: bool


def read_intraday(contract, session, auth, pacer, *, trace=None, clock=None,
                  date_only=False, allow_fallback=True, require_order=False, stopped=None):
    """Fetch an exact contract, validating the primary response before considering a fallback."""
    requested_at = None

    def before_fetch():
        nonlocal requested_at
        dhan_auth.check_cancelled(stopped)
        pacer.before_fetch()
        dhan_auth.check_cancelled(stopped)
        requested_at = clock() if clock is not None else dt.datetime.now(dhan.IST)

    def fetch(use_dates):
        options = dhan.intraday_date_bounds(session, same_ist_day=not use_dates)
        if trace is not None:
            trace.update(options)
            if use_dates:
                trace["date_only"] = True
        pacer.check_cooldown()
        payload = dhan.authenticated_intraday(auth, contract.security_id, before_fetch=before_fetch,
                                             session=session, same_ist_day=not use_dates, stopped=stopped)
        if trace is not None:
            trace.update(response_date_summary(payload))
        if isinstance(payload, dict):
            if any(payload.get(k) for k in ("partial", "truncated", "hasMore")) or payload.get("complete") is False:
                raise dhan.SessionError("Dhan indicated that the intraday response is partial.")
            if any(k in payload for k in ("errorCode", "errorMessage", "error")) or (
                    "status" in payload and payload["status"] not in ("success", "SUCCESS")):
                code = payload.get("errorCode")
                if code in ("DH-904", "805", 805):
                    pacer.defer(None)
                    raise ChartError("Dhan reported a rate limit. Wait before retrying.", 429,
                                     outcome="request_failed", stop_batch=True)
                if code in ("DH-902", "DH-903"):
                    messages = {"DH-902": "Dhan rejected data access (DH-902).",
                                "DH-903": "Dhan rejected segment access (DH-903)."}
                    raise ChartError(messages[code], 502, outcome="request_failed", stop_batch=True)
                raise ChartError("Dhan intraday returned an error or an unexpected response.", 502,
                                 outcome="request_failed")
        candles = dhan.normalize_intraday(payload, session=session, security_id=contract.security_id,
                    expiry=iso_date(contract.expiry), strike=Decimal(contract.strike), side=contract.side,
                    bounds=None, allow_next_day=use_dates, deduplicate=require_order or use_dates,
                    require_order=require_order or use_dates)
        if any(p >= 1_000_000_000 for c in candles for p in c.prices):
            raise dhan.SessionError("Dhan returned a price outside the supported chart range.")
        return IntradayBatch(candles, requested_at, use_dates)

    try:
        batch = fetch(date_only)
        if not batch.candles and not date_only and allow_fallback:
            batch = fetch(True)
        return batch
    except dhan_auth.AuthError as exc:
        raise ChartError(str(exc), 502, outcome="request_failed", stop_batch=True) from None
    except dhan.DhanRequestError as exc:
        if exc.status == 429:
            pacer.defer(exc.retry_after)
            raise ChartError("Dhan historical data returned HTTP 429. Wait before retrying.", 429,
                             outcome="request_failed", stop_batch=True) from None
        raise ChartError(str(exc), 502, outcome="request_failed", stop_batch=exc.status in (401, 403)) from None
    except dhan.SessionError as exc:
        raise ChartError(str(exc), 502) from None


def fetch_session(store, contract, session, auth, pacer, *, trace=None):
    session_key = session.isoformat()
    if iso_date(contract.expiry) < today_ist():
        raise ChartError("This option has expired. Previously saved charts can still be opened.", stop_batch=True)
    candles = read_intraday(contract, session, auth, pacer, trace=trace, allow_fallback=False).candles
    if not candles:
        raise ChartError("Dhan returned no bars for this contract and IST date.", 422, outcome="no_bars")
    if not any(c.raw_volume > 0 for c in candles):
        raise ChartError("Dhan returned no traded minute candles for that exact contract and IST date.", 422)
    rows = [(c.timestamp.isoformat(), *map(str, c.prices), str(c.raw_volume)) for c in candles]
    # Prepare the response before publishing the snapshot. Another process may have saved it meanwhile.
    response = chart_response((0, *contract, session_key, len(rows)), rows, cached=False)
    with closing(store.db()) as db, db:
        db.execute("begin immediate")
        record = existing_record(db, contract, session_key)
        if record is not None:
            if read_rows(db, record) != rows:
                raise ChartError("Dhan candles conflict with an existing snapshot. Existing data was preserved.", 409)
            response.update(id=record[0], cached=True)
        else:
            key = db.execute("insert into dhan_minute_sessions "
                             "(source,symbol,instrument,security_id,expiry,strike,side,session,candle_count) "
                             "values (?,?,?,?,?,?,?,?,?)",
                             (SOURCE, dhan.SYMBOL, dhan.INSTRUMENT, *contract, session_key, len(rows))).lastrowid
            db.executemany("insert into dhan_minute_bars "
                           "(session_id,timestamp,open,high,low,close,volume_raw) values (?,?,?,?,?,?,?)",
                           ((key, *row) for row in rows))
            response["id"] = key
    return response


def load(store, request, pacer, auth):
    if set(request) != CONTRACT_FIELDS | {"session"}:
        raise ChartError("Choose an exact NATGASMINI option and one IST date.")
    contract = contract_from_fields(request)
    session = iso_date(request["session"])
    today = today_ist()
    validate_dates(contract, [session], today)
    cached = cached_chart(store, contract, session)
    if cached is not None:
        return cached
    pacer.check_cooldown()
    verify_lookup(contract, today)
    return fetch_session(store, contract, session, auth, pacer)


def prepare_batch(request):
    fields = set(request) - {"diagnostics"}
    if fields not in (CONTRACT_FIELDS | {"start", "end"}, CONTRACT_FIELDS | {"dates"}):
        raise ChartError("Choose one exact active option and a date range, or retry unresolved dates.")
    contract = contract_from_fields(request)
    diagnostics = request.get("diagnostics", False)
    if type(diagnostics) is not bool:
        raise ChartError("Date diagnostics must be enabled or disabled.")
    if "dates" in fields:
        values = request["dates"]
        if not isinstance(values, list) or not 1 <= len(values) <= MAX_BATCH_DATES:
            raise ChartError("Retry between one and five completed IST dates.")
        dates = sorted(iso_date(value) for value in values)
        if len(dates) != len(set(dates)):
            raise ChartError("Retry dates must be unique.")
    else:
        start, end = iso_date(request["start"]), iso_date(request["end"])
        count = (end - start).days + 1
        if not 1 <= count <= MAX_BATCH_DATES:
            raise ChartError("Choose a range of one to five calendar dates, inclusive.")
        dates = [start + dt.timedelta(days=i) for i in range(count)]
    validate_dates(contract, dates, today_ist())
    return contract, dates, diagnostics


def stream_batch(store, contract, dates, auth, pacer, *, diagnostics=False):
    yield {"event": "start", "contract": contract.details(), "dates": [day.isoformat() for day in dates]}
    verified, stopped = False, None
    for day in dates:
        date = day.isoformat()
        yield {"event": "checking", "date": date}
        result = {"event": "result", "date": date}
        try:
            chart = cached_chart(store, contract, day)
            if chart is None:
                if stopped:
                    yield {**result, "status": "request_failed", "attempted": False,
                           "detail": f"Not attempted after the batch stopped. {stopped}"}
                    continue
                if not verified:
                    pacer.check_cooldown()
                    try:
                        verify_lookup(contract, today_ist())
                    except ChartError as exc:
                        stopped = str(exc)
                        raise ChartError(stopped, exc.status, outcome=exc.outcome, stop_batch=True) from None
                    verified = True
                trace = {} if diagnostics else None
                try:
                    chart = fetch_session(store, contract, day, auth, pacer, trace=trace)
                finally:
                    if trace:
                        result["diagnostics"] = trace
            yield {**result, "status": "already_saved" if chart["cached"] else "saved", "id": chart["id"],
                   "candle_count": chart["candle_count"], "coverage": chart["coverage"]}
        except ChartError as exc:
            if exc.stop_batch:
                stopped = str(exc)
            yield {**result, "status": exc.outcome, "detail": str(exc)}
        except (ValueError, ArithmeticError, sqlite3.Error):
            yield {**result, "status": "invalid", "detail": "Could not validate or save this snapshot."}
    yield {"event": "done"}
