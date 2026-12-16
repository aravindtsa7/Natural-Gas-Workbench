"""Offline close-breakout research on saved, exact Dhan minute candles."""

import datetime as dt
import hashlib
import json
import re
from contextlib import closing
from decimal import Decimal, InvalidOperation, localcontext
from typing import NamedTuple

import dhan_chart
from mcx_option_session import INSTRUMENT, IST, MINUTE, SYMBOL, SessionError, check_ohlc


STRATEGY = "Close breakout research v1"
SOURCE_FILTER = "s.source=? and s.symbol=? and s.instrument=?"
SOURCE_FIELDS = (dhan_chart.SOURCE, SYMBOL, INSTRUMENT)
RUN_FIELDS = {"session_id", "lookback", "round_trip_fee", "slippage_per_fill", "cutoff"}


class BacktestError(ValueError):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def init(db):
    db.execute("""
        create table if not exists research_backtest_runs (
            id integer primary key,
            created_at text not null,
            session_id integer not null,
            input_metadata text not null,
            input_bars text not null,
            input_hash text not null,
            settings text not null,
            result text not null
        )
    """)
    db.commit()


def checked_id(key, label):
    if type(key) is not int or not 0 < key < 2**63:
        raise BacktestError(f"Choose a {label}.")
    return key


def state(store):
    with closing(store.db()) as db:
        sessions = db.execute(f"""
            select s.id,s.security_id,s.expiry,s.strike,s.side,s.session,s.candle_count,
                   min(b.timestamp),max(b.timestamp),count(b.timestamp)
            from dhan_minute_sessions s left join dhan_minute_bars b on b.session_id=s.id
            where {SOURCE_FILTER} and s.session<?
            group by s.id order by s.session desc,s.id desc
        """, (*SOURCE_FIELDS, dhan_chart.today_ist().isoformat())).fetchall()
        runs = db.execute("select id,created_at,input_metadata from research_backtest_runs "
                          "order by id desc").fetchall()
    return {
        "sessions": [{**dhan_chart.session_details(row[:7]), "first": row[7], "last": row[8], "stored_count": row[9]}
                     for row in sessions],
        "runs": [{"id": key, "created_at": created, "input": json.loads(metadata)}
                 for key, created, metadata in runs],
    }


def read_snapshot(store, key):
    with closing(store.db()) as db, db:
        db.execute("begin")
        record = db.execute(f"""
            select s.id,s.security_id,s.expiry,s.strike,s.side,s.session,s.candle_count
            from dhan_minute_sessions s where s.id=? and {SOURCE_FILTER}
        """, (key, *SOURCE_FIELDS)).fetchone()
        if record is None:
            raise BacktestError("Choose a saved exact NATGASMINI Dhan 1-minute snapshot.", 404)
        details = dhan_chart.session_details(record)
        try:
            contract = dhan_chart.contract_from_fields(details["contract"])
            session = dhan_chart.iso_date(details["session"])
            if session > dt.date.fromisoformat(contract.expiry) or session >= dhan_chart.today_ist():
                raise BacktestError("The snapshot must be for a completed IST session on or before contract expiry.", 422)
            rows = dhan_chart.read_rows(db, record)
        except dhan_chart.ChartError as exc:
            raise BacktestError(str(exc), 422) from None
    return snapshot_metadata(record), rows


def snapshot_metadata(record):
    details = dhan_chart.session_details(record)
    return {"source": dhan_chart.SOURCE, "interval_minutes": 1, "contract": details["contract"],
            "session": details["session"], "candle_count": details["candle_count"]}


def cost(value, label):
    if not isinstance(value, str) or not re.fullmatch(r"(?:[0-9]{1,9}(?:\.[0-9]{1,6})?|\.[0-9]{1,6})", value):
        raise BacktestError(f"Enter an explicit non-negative {label} per price unit, with up to six decimals.")
    return format(Decimal(value).normalize(), "f")


def checked_lookback(lookback):
    if type(lookback) is not int or not 2 <= lookback <= 60:
        raise BacktestError("Choose a lookback of 2 to 60 completed candles.")
    return lookback


def checked_minute(value, label):
    if not isinstance(value, str) or not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", value):
        raise BacktestError(f"Enter a {label} in HH:MM IST.")
    return value


def execution_settings(request):
    cutoff = checked_minute(request["cutoff"], "flat-by cutoff")
    return {"round_trip_fee": cost(request["round_trip_fee"], "round-trip fee"),
            "slippage_per_fill": cost(request["slippage_per_fill"], "slippage per fill"),
            "cutoff": cutoff}


def strategy_settings(request):
    return {"strategy": STRATEGY, "lookback": checked_lookback(request["lookback"]), **execution_settings(request)}


def day_settings(settings, session):
    result = settings.copy()
    cutoff = result.pop("cutoff")
    result["cutoff_ist"] = f"{session}T{cutoff}:00+05:30"
    return result


def run_settings(request, session):
    return day_settings(strategy_settings(request), session)


def validate_bars(metadata, rows):
    if (metadata["source"] != dhan_chart.SOURCE or metadata["interval_minutes"] != 1 or
            (metadata["contract"]["symbol"], metadata["contract"]["instrument"]) != (SYMBOL, INSTRUMENT)):
        raise BacktestError("Only saved exact NATGASMINI Dhan 1-minute snapshots can be used.", 422)
    if not rows or len(rows) != metadata["candle_count"]:
        raise BacktestError("The snapshot has an inconsistent candle count.", 422)

    session = dt.date.fromisoformat(metadata["session"])
    times, prices, seen = [], [], set()
    for value, opening, high, low, close, _raw_volume in rows:
        try:
            timestamp = dt.datetime.fromisoformat(value)
            ohlc = tuple(map(Decimal, (opening, high, low, close)))
        except (ValueError, TypeError, InvalidOperation):
            raise BacktestError("The saved snapshot contains an invalid timestamp or price.", 422) from None
        if timestamp.utcoffset() != IST.utcoffset(None) or timestamp.date() != session or timestamp.second or timestamp.microsecond:
            raise BacktestError("The saved snapshot contains a candle outside the selected IST minute date.", 422)
        if timestamp in seen:
            raise BacktestError(f"Duplicate candle at {timestamp.isoformat()}.", 422)
        if not all(p.is_finite() and 0 <= p < 1_000_000_000 for p in ohlc):
            raise BacktestError("The saved snapshot contains an invalid price.", 422)
        try:
            check_ohlc(ohlc, "saved Dhan candle")
        except SessionError as exc:
            raise BacktestError(str(exc), 422) from None
        seen.add(timestamp)
        times.append(timestamp)
        prices.append(ohlc)
    for previous, current in zip(times, times[1:]):
        if current - previous != MINUTE:
            raise BacktestError(f"Gap or out-of-order candle after {previous.isoformat()}. A contiguous next-minute execution bar is required.", 422)
    return times, prices


def calculate(metadata, rows, settings):
    if settings["strategy"] != STRATEGY:
        raise BacktestError("Unknown research strategy version.", 422)
    times, prices = validate_bars(metadata, rows)
    return close_breakout(times, prices, settings, find_cutoff(times, settings), settings["lookback"])


def find_cutoff(times, settings):
    cutoff = dt.datetime.fromisoformat(settings["cutoff_ist"])
    if cutoff not in times:
        raise BacktestError("The flat-by cutoff candle is unavailable in the saved snapshot.", 422)
    return times.index(cutoff)


class SignalRule(NamedTuple):
    first_signal: int
    level_field: str
    level_at: object


def signal_rule(cutoff_index, first_signal, level_field, level_at, window_label):
    if cutoff_index < first_signal + 2:
        raise BacktestError(f"The cutoff leaves too few candles for the {window_label}, entry and exit.", 422)
    return SignalRule(first_signal, level_field, level_at)


def close_breakout_rule(cutoff_index, lookback):
    def signal_level(prices, i):
        threshold = max(bar[1] for bar in prices[i - lookback:i])
        return threshold if prices[i][3] > threshold else None

    return signal_rule(cutoff_index, lookback, "breakout_level", signal_level, "lookback")


def close_breakout(times, prices, settings, cutoff_index, lookback):
    return model_session(times, prices, settings, cutoff_index, close_breakout_rule(cutoff_index, lookback))


def signal_at(rule, prices, i, cutoff_index):
    return rule.level_at(prices, i) if rule.first_signal <= i < cutoff_index - 1 else None


def signal_fields(rule, timestamp, close, level):
    return {"signal_candle": timestamp.isoformat(), "signal_completed": (timestamp + MINUTE).isoformat(),
            "signal_close": str(close), rule.level_field: str(level)}


def model_session(times, prices, settings, cutoff_index, rule):
    """Model the earliest completed signal before the cutoff entry limit."""
    trades = []
    for i in range(rule.first_signal, cutoff_index - 1):
        threshold = signal_at(rule, prices, i, cutoff_index)
        if threshold is None:
            continue
        entry_open, exit_open = prices[i + 1][0], prices[cutoff_index][0]
        trades.append({**signal_fields(rule, times[i], prices[i][3], threshold),
                       "entry_time": times[i + 1].isoformat(), "exit_time": times[cutoff_index].isoformat(),
                       "entry_bar_open": str(entry_open), "exit_bar_open": str(exit_open),
                       **trade_costs(entry_open, exit_open, settings)})
        break
    return {"trades": trades, "net_per_unit": trades[0]["net_per_unit"] if trades else "0",
            "coverage": {"first": times[0].isoformat(), "last": times[-1].isoformat(),
                         "candle_count": len(times), "full_session_verified": False}}


def trade_costs(entry_open, exit_open, settings):
    fee = Decimal(settings["round_trip_fee"])
    slip = Decimal(settings["slippage_per_fill"])
    # Prices and each cost are below 1e9. Keep every fractional place through the modeled P&L.
    with localcontext() as context:
        context.prec = max(28, 12 - min(x.as_tuple().exponent for x in (entry_open, exit_open, fee, slip)))
        entry_fill, exit_fill = modeled_buy(entry_open, slip), exit_open - slip
        if exit_fill < 0:
            raise BacktestError("Slippage would put the modeled exit below zero.", 422)
        gross = exit_open - entry_open
        net = exit_fill - entry_fill - fee
        total_slippage = slip * 2
    return {"modeled_entry": str(entry_fill), "modeled_exit": str(exit_fill), "gross_per_unit": str(gross),
            "round_trip_fee": str(fee), "total_slippage": str(total_slippage), "net_per_unit": str(net)}


def modeled_buy(entry_open, slip):
    with localcontext() as context:
        context.prec = max(28, 12 - min(entry_open.as_tuple().exponent, slip.as_tuple().exponent))
        return entry_open + slip


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def fingerprint(metadata, bars):
    return hashlib.sha256((metadata + "\n" + bars).encode("utf-8")).hexdigest()


def run(store, request):
    if set(request) != RUN_FIELDS:
        raise BacktestError("Choose a saved session, lookback, cutoff, fee and slippage.")
    key = checked_id(request["session_id"], "saved Dhan session")
    metadata, rows = read_snapshot(store, key)
    settings = run_settings(request, metadata["session"])
    result = calculate(metadata, rows, settings)
    encoded_meta, encoded_rows = encode(metadata), encode(rows)
    digest = fingerprint(encoded_meta, encoded_rows)
    created = dt.datetime.now(IST).isoformat(timespec="seconds")
    with closing(store.db()) as db, db:
        run_id = db.execute("insert into research_backtest_runs "
                            "(created_at,session_id,input_metadata,input_bars,input_hash,settings,result) "
                            "values (?,?,?,?,?,?,?)", (created, key, encoded_meta, encoded_rows, digest,
                                                        encode(settings), encode(result))).lastrowid
    return {"id": run_id, "session_id": key, "created_at": created, "input": metadata,
            "input_hash": digest, "settings": settings, "result": result}


def view(store, run_id):
    key = checked_id(run_id, "saved research report")
    with closing(store.db()) as db:
        row = db.execute("select created_at,session_id,input_metadata,input_bars,input_hash,settings,result "
                         "from research_backtest_runs where id=?", (key,)).fetchone()
    if row is None:
        raise BacktestError("This research report is not saved.", 404)
    created, session_id, metadata, bars, digest, settings, result = row
    if fingerprint(metadata, bars) != digest:
        raise BacktestError("The saved research input failed its hash check.", 409)
    metadata, rows, settings, result = map(json.loads, (metadata, bars, settings, result))
    if calculate(metadata, rows, settings) != result:
        raise BacktestError("The saved research ledger differs from the calculation for this input.", 409)
    return {"id": key, "session_id": session_id, "created_at": created, "input": metadata,
            "input_hash": digest, "settings": settings, "result": result}


def dispatch(store, path, request):
    if path == "/api/research-state" and not request:
        return state(store)
    if path == "/api/research-run":
        return run(store, request)
    if path == "/api/research-report" and set(request) == {"id"}:
        return view(store, request["id"])
    raise BacktestError("Unknown research action or fields.")
