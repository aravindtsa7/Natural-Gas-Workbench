"""Combine independent offline runs of the existing session strategy."""

import datetime as dt
import json
from contextlib import closing
from decimal import Decimal, localcontext

import dhan_chart
import research_backtest as daily


RUN_FIELDS = (dhan_chart.CONTRACT_FIELDS |
              {"start", "end", "lookback", "round_trip_fee", "slippage_per_fill", "cutoff"})
EXACT_FILTER = (f"{daily.SOURCE_FILTER} and s.security_id=? and s.expiry=? and s.strike=? and s.side=?")


def init(db):
    db.execute("""
        create table if not exists research_multi_session_runs (
            id integer primary key,
            created_at text not null,
            input_metadata text not null,
            saved_inputs text not null,
            fingerprint text not null,
            result text not null
        )
    """)
    db.commit()


def saved_contracts(db, today):
    records = db.execute(f"""
        select distinct s.security_id,s.expiry,s.strike,s.side
        from dhan_minute_sessions s where {daily.SOURCE_FILTER} and s.session<? and s.session<=s.expiry
        order by s.expiry,cast(s.strike as real),s.side,s.security_id
    """, (*daily.SOURCE_FIELDS, today.isoformat())).fetchall()
    return [dhan_chart.Contract(*record).details() for record in records]


def state(store):
    today = dhan_chart.today_ist()
    with closing(store.db()) as db:
        contracts = saved_contracts(db, today)
        reports = db.execute("select id,created_at,input_metadata from research_multi_session_runs "
                             "order by id desc").fetchall()
    return {"contracts": contracts,
            "latest_date": (today - dt.timedelta(days=1)).isoformat(),
            "reports": [{"id": key, "created_at": created, "input": json.loads(metadata)}
                        for key, created, metadata in reports]}


def snapshot_records(db, contract, start, end, today, *, require_contract=True):
    exact = (*daily.SOURCE_FIELDS, *contract)
    if require_contract and db.execute(f"select 1 from dhan_minute_sessions s where {EXACT_FILTER} "
                  "and s.session<? and s.session<=s.expiry limit 1", (*exact, today.isoformat())).fetchone() is None:
        raise daily.BacktestError("Choose one exact saved NATGASMINI Dhan 1-minute contract.", 404)
    return db.execute(f"""
            select s.id,s.security_id,s.expiry,s.strike,s.side,s.session,s.candle_count
            from dhan_minute_sessions s where {EXACT_FILTER} and s.session between ? and ?
            order by s.session
        """, (*exact, start, end)).fetchall()


def read_snapshots(store, contract, start, end, today):
    with closing(store.db()) as db, db:
        db.execute("begin")
        records = snapshot_records(db, contract, start, end, today)
        return {record[5]: {"metadata": daily.snapshot_metadata(record),
                            "bars": dhan_chart.read_rows(db, record, require_count=False)}
                for record in records}


def calculate(context, settings, snapshots):
    start, end = map(dt.date.fromisoformat, (context["start"], context["end"]))
    days = []
    for offset in range((end - start).days + 1):
        session = (start + dt.timedelta(days=offset)).isoformat()
        snapshot = snapshots.get(session)
        day = {"session": session, "input_hash": None, "coverage": None, "trades": [], "status": "skipped"}
        days.append(day)
        if snapshot is not None:
            metadata, bars = snapshot["metadata"], snapshot["bars"]
            day["input_hash"] = daily.fingerprint(daily.encode(metadata), daily.encode(bars))
        if session > context["contract"]["expiry"]:
            day["reason"] = "Date is after the selected contract's expiry."
        elif snapshot is None:
            day["reason"] = "No saved snapshot for this exact contract and IST date."
        else:
            if (metadata["contract"] != context["contract"] or metadata["session"] != session or
                    metadata["source"] != context["source"] or metadata["interval_minutes"] != context["interval_minutes"]):
                raise daily.BacktestError("A saved input does not match the combined report's contract or date.", 409)
            try:
                result = daily.calculate(metadata, bars, daily.day_settings(settings, session))
            except daily.BacktestError as exc:
                day["reason"] = str(exc)
            else:
                day.update(result, status="traded" if result["trades"] else "no_trade")
    return summarize(days)


def summarize(days):
    # Read P&L only from closed modeled trades, in the order of their independent sessions.
    fields = {"gross_per_unit": "gross_per_unit", "fees_per_unit": "round_trip_fee",
              "slippage_per_unit": "total_slippage", "net_per_unit": "net_per_unit"}
    closed = [trade for day in days for trade in day["trades"]]
    values = [Decimal(trade[field]) for trade in closed for field in fields.values()]
    least_place = min((v.as_tuple().exponent for v in values), default=0)
    greatest_place = max((v.adjusted() for v in values), default=0)
    usable_count = sum(day["status"] != "skipped" for day in days)
    with localcontext() as decimals:
        decimals.prec = max(28, greatest_place - least_place + len(str(len(closed))) + 2)
        totals = dict.fromkeys(fields, Decimal(0))
        peak = max_drawdown = drawdown = Decimal(0)
        for day in days:
            if day["status"] == "skipped":
                day.update(dict.fromkeys((*fields, "trade_count", "cumulative_net_per_unit", "drawdown_per_unit")))
                continue
            day_amounts = dict.fromkeys(fields, Decimal(0))
            for trade in day["trades"]:
                for name, field in fields.items():
                    amount = Decimal(trade[field])
                    day_amounts[name] += amount
                    totals[name] += amount
                equity = totals["net_per_unit"]
                peak = max(peak, equity)
                drawdown = peak - equity
                max_drawdown = max(max_drawdown, drawdown)
            day.update({name: str(amount) for name, amount in day_amounts.items()},
                       trade_count=len(day["trades"]), cumulative_net_per_unit=str(totals["net_per_unit"]),
                       drawdown_per_unit=str(drawdown))
        summary = {name: str(amount) if usable_count else None for name, amount in totals.items()}
        summary.update(requested_sessions=len(days), usable_sessions=usable_count, skipped_sessions=len(days)-usable_count,
                       zero_trade_sessions=sum(day["status"] == "no_trade" for day in days), trade_count=len(closed),
                       cumulative_net_per_unit=summary["net_per_unit"],
                       max_drawdown_per_unit=str(max_drawdown) if usable_count else None)
    return {"days": days, "summary": summary}


def run(store, request):
    if set(request) != RUN_FIELDS:
        raise daily.BacktestError("Choose one saved contract, a date range, and explicit strategy settings.")
    contract = dhan_chart.contract_from_fields(request)
    start, end = dhan_chart.iso_date(request["start"]), dhan_chart.iso_date(request["end"])
    today = dhan_chart.today_ist()
    if start > end or end >= today:
        raise daily.BacktestError("Choose an ordered range of completed IST dates before today.")
    settings = daily.strategy_settings(request)
    context = {"contract": contract.details(), "source": dhan_chart.SOURCE, "interval_minutes": 1,
               "start": start.isoformat(), "end": end.isoformat()}
    snapshots = read_snapshots(store, contract, context["start"], context["end"], today)
    result = calculate(context, settings, snapshots)
    metadata = daily.encode(context)
    inputs = daily.encode({"settings": settings, "snapshots": snapshots})
    fingerprint = daily.fingerprint(metadata, inputs)
    created = dt.datetime.now(daily.IST).isoformat(timespec="seconds")
    with closing(store.db()) as db, db:
        key = db.execute("insert into research_multi_session_runs "
                         "(created_at,input_metadata,saved_inputs,fingerprint,result) values (?,?,?,?,?)",
                         (created, metadata, inputs, fingerprint, daily.encode(result))).lastrowid
    return {"id": key, "created_at": created, "input": context, "settings": settings,
            "fingerprint": fingerprint, "result": result}


def view(store, run_id):
    key = daily.checked_id(run_id, "saved combined research report")
    with closing(store.db()) as db:
        record = db.execute("select created_at,input_metadata,saved_inputs,fingerprint,result "
                            "from research_multi_session_runs where id=?", (key,)).fetchone()
    if record is None:
        raise daily.BacktestError("This combined research report is not saved.", 404)
    created, metadata, inputs, fingerprint, result = record
    if daily.fingerprint(metadata, inputs) != fingerprint:
        raise daily.BacktestError("The combined report's saved inputs failed their hash check.", 409)
    context, inputs, result = map(json.loads, (metadata, inputs, result))
    settings = inputs["settings"]
    if calculate(context, settings, inputs["snapshots"]) != result:
        raise daily.BacktestError("The combined ledger differs from the calculation for its saved inputs.", 409)
    return {"id": key, "created_at": created, "input": context, "settings": settings,
            "fingerprint": fingerprint, "result": result}


def dispatch(store, path, request):
    if path == "/api/research-multi-state" and not request:
        return state(store)
    if path == "/api/research-multi-run":
        return run(store, request)
    if path == "/api/research-multi-report" and set(request) == {"id"}:
        return view(store, request["id"])
    raise daily.BacktestError("Unknown multi-session research action or fields.")
