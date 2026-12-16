"""Offline comparison of versioned price signals on common saved option sessions."""

import datetime as dt
import json
from contextlib import closing

import dhan_chart
import multi_session_research as multi
import research_backtest as daily


BASELINE = "close-breakout-v1"
OPENING = "opening-range-v1"
REBOUND = "rolling-rebound-v1"
DEFINITIONS = {
    BASELINE: (daily.STRATEGY, "Signal when a completed candle closes above the highest high of the previous N candles."),
    OPENING: ("Opening-range breakout v1", "Freeze the high of the first N contiguous candles from the configured IST start. Signal on a later completed close above that high."),
    REBOUND: ("Rolling-range rebound v1", "Signal when a completed candle trades below the lowest low of the previous N candles and closes back above it."),
}
FILL_MODEL = {
    "version": "Next contiguous open v1",
    "position": "One long trade at most per strategy per session. Flat at the cutoff with no overnight carry.",
    "entry": "Buy at the next contiguous candle open after a completed signal, strictly before the cutoff.",
    "exit": "Sell at the configured cutoff candle open. No intrabar stops or targets.",
    "costs": "Add slippage to the buy and subtract it from the sell. Deduct the round-trip fee once per closed trade.",
    "unit": "Modeled fills and P&L per price unit without bid/ask data or volume inputs.",
}
RUN_FIELDS = dhan_chart.CONTRACT_FIELDS | {"start", "end", "cutoff", "round_trip_fee", "slippage_per_fill", "strategies"}


def init(db):
    db.execute("""
        create table if not exists research_strategy_comparisons (
            id integer primary key,
            created_at text not null,
            input_metadata text not null,
            saved_inputs text not null,
            fingerprint text not null,
            result text not null
        )
    """)
    db.commit()


def state(store):
    today = dhan_chart.today_ist()
    with closing(store.db()) as db:
        contracts = multi.saved_contracts(db, today)
        records = db.execute("select id,created_at,input_metadata from research_strategy_comparisons "
                             "order by id desc").fetchall()
    return {"contracts": contracts, "latest_date": (today - dt.timedelta(days=1)).isoformat(),
            "reports": [{"id": key, "created_at": created, "input": json.loads(metadata)}
                        for key, created, metadata in records]}


def strategy_configs(selected, cutoff):
    if not isinstance(selected, list) or not 1 <= len(selected) <= len(DEFINITIONS):
        raise daily.BacktestError("Select at least one of the listed strategy versions.")
    configs, seen = [], set()
    for item in selected:
        if not isinstance(item, dict) or set(item) != {"id", "parameters"}:
            raise daily.BacktestError("Choose a strategy version and its explicit parameters.")
        key, params = item["id"], item["parameters"]
        if not isinstance(key, str) or key not in DEFINITIONS or key in seen:
            raise daily.BacktestError("Select known strategy versions without duplicates.")
        required = {"window", "session_start"} if key == OPENING else {"lookback"}
        if not isinstance(params, dict) or set(params) != required:
            raise daily.BacktestError(f"Enter all parameters for {DEFINITIONS[key][0]}.")
        if key == BASELINE:
            daily.checked_lookback(params["lookback"])
        else:
            window = params["window" if key == OPENING else "lookback"]
            if type(window) is not int or not 1 <= window <= 1440:
                raise daily.BacktestError("Choose a candle window from 1 to 1440 minutes.")
        if key == OPENING and daily.checked_minute(params["session_start"], "session start") >= cutoff:
            raise daily.BacktestError("The opening-range session start must be before the flat-by cutoff.")
        name, definition = DEFINITIONS[key]
        configs.append({"id": key, "name": name, "definition": definition, "parameters": params})
        seen.add(key)
    return configs


def opening_range_rule(times, cutoff_index, session, params, total_bars):
    opening_time = dt.datetime.fromisoformat(f"{session}T{params['session_start']}:00+05:30")
    if opening_time not in times:
        raise daily.BacktestError("The configured opening-range start candle is unavailable.", 422)
    opening_index = times.index(opening_time)
    first_signal = opening_index + params["window"]
    if first_signal > total_bars:
        raise daily.BacktestError("The saved snapshot does not contain the entire opening range.", 422)
    def signal_level(prices, i):
        threshold = max(bar[1] for bar in prices[opening_index:first_signal])
        return threshold if prices[i][3] > threshold else None

    return daily.signal_rule(cutoff_index, first_signal, "opening_range_high", signal_level, "opening range")


def rolling_rebound_rule(cutoff_index, lookback):
    def signal_level(prices, i):
        threshold = min(bar[2] for bar in prices[i - lookback:i])
        return threshold if prices[i][2] < threshold < prices[i][3] else None

    return daily.signal_rule(cutoff_index, lookback, "previous_range_low", signal_level, "lookback")


def strategy_rule(config, times, cutoff_index, session, *, total_bars=None):
    key, params = config["id"], config["parameters"]
    if key == BASELINE:
        return daily.close_breakout_rule(cutoff_index, params["lookback"])
    if key == OPENING:
        return opening_range_rule(times, cutoff_index, session, params, len(times) if total_bars is None else total_bars)
    if key == REBOUND:
        return rolling_rebound_rule(cutoff_index, params["lookback"])
    raise daily.BacktestError("Unknown research strategy version.", 409)


def evaluate_strategies(context, snapshot, session):
    metadata, bars = snapshot["metadata"], snapshot["bars"]
    if any(metadata[k] != context[k] for k in ("contract", "source", "interval_minutes")) or metadata["session"] != session:
        raise daily.BacktestError("A saved input does not match this comparison's exact contract or date.", 409)
    settings = daily.day_settings(context["settings"], session)
    results, failures = {}, []
    try:
        times, prices = daily.validate_bars(metadata, bars)
        cutoff_index = daily.find_cutoff(times, settings)
    except daily.BacktestError as exc:
        return results, [{"strategy_id": None, "reason": str(exc)}]
    for config in context["strategies"]:
        key = config["id"]
        try:
            rule = strategy_rule(config, times, cutoff_index, session)
            result = daily.model_session(times, prices, settings, cutoff_index, rule)
        except daily.BacktestError as exc:
            failures.append({"strategy_id": key, "reason": str(exc)})
        else:
            results[key] = result
    return results, failures


def calculate(context, snapshots):
    configs = context["strategies"]
    references = [{"id": config["id"], "parameters": config["parameters"]} for config in configs]
    if (configs != strategy_configs(references, context["settings"]["cutoff"]) or
            context["fill_model"] != FILL_MODEL):
        raise daily.BacktestError("The saved strategy definition or fill model is unsupported.", 409)
    start, end = map(dt.date.fromisoformat, (context["start"], context["end"]))
    days = {config["id"]: [] for config in configs}
    common, excluded, hashes = [], [], {}
    for offset in range((end - start).days + 1):
        session = (start + dt.timedelta(days=offset)).isoformat()
        snapshot = snapshots.get(session)
        hashes[session] = None if snapshot is None else daily.fingerprint(
            daily.encode(snapshot["metadata"]), daily.encode(snapshot["bars"]))
        if session > context["contract"]["expiry"]:
            failures = [{"strategy_id": None, "reason": "Date is after the selected contract's expiry."}]
        elif snapshot is None:
            failures = [{"strategy_id": None, "reason": "No saved snapshot for this exact contract and IST date."}]
        else:
            results, failures = evaluate_strategies(context, snapshot, session)
        if failures:
            excluded.append({"session": session, "reasons": failures})
            for series in days.values():
                series.append({"session": session, "status": "skipped", "trades": []})
        else:
            common.append(session)
            for key, series in days.items():
                result = results[key]
                series.append({"session": session, **result, "status": "traded" if result["trades"] else "no_trade"})
    return {"common_dates": common, "excluded_dates": excluded, "snapshot_hashes": hashes,
            "strategies": {key: multi.summarize(series) for key, series in days.items()}}


def run(store, request):
    if set(request) != RUN_FIELDS:
        raise daily.BacktestError("Choose one exact saved contract, completed dates, strategies, cutoff and costs.")
    contract = dhan_chart.contract_from_fields(request)
    start, end = dhan_chart.iso_date(request["start"]), dhan_chart.iso_date(request["end"])
    today = dhan_chart.today_ist()
    if start > end or end >= today:
        raise daily.BacktestError("Choose an ordered range of completed IST dates before today.")
    settings = daily.execution_settings(request)
    configs = strategy_configs(request["strategies"], settings["cutoff"])
    context = {"contract": contract.details(), "source": dhan_chart.SOURCE, "interval_minutes": 1,
               "start": start.isoformat(), "end": end.isoformat(), "settings": settings, "strategies": configs,
               "fill_model": FILL_MODEL}
    snapshots = multi.read_snapshots(store, contract, context["start"], context["end"], today)
    result = calculate(context, snapshots)
    metadata, saved_inputs = daily.encode(context), daily.encode(snapshots)
    digest = daily.fingerprint(metadata, saved_inputs)
    created = dt.datetime.now(daily.IST).isoformat(timespec="seconds")
    with closing(store.db()) as db, db:
        key = db.execute("insert into research_strategy_comparisons "
                         "(created_at,input_metadata,saved_inputs,fingerprint,result) values (?,?,?,?,?)",
                         (created, metadata, saved_inputs, digest, daily.encode(result))).lastrowid
    return {"id": key, "created_at": created, "input": context, "fingerprint": digest, "result": result}


def view(store, run_id):
    key = daily.checked_id(run_id, "saved strategy comparison")
    with closing(store.db()) as db:
        record = db.execute("select created_at,input_metadata,saved_inputs,fingerprint,result "
                            "from research_strategy_comparisons where id=?", (key,)).fetchone()
    if record is None:
        raise daily.BacktestError("This strategy comparison is not saved.", 404)
    created, metadata, inputs, digest, result = record
    if daily.fingerprint(metadata, inputs) != digest:
        raise daily.BacktestError("The comparison's frozen inputs failed their hash check.", 409)
    try:
        context, snapshots, result = map(json.loads, (metadata, inputs, result))
        verified = calculate(context, snapshots)
    except (ValueError, TypeError, KeyError) as exc:
        detail = str(exc) if isinstance(exc, daily.BacktestError) else "Could not replay the comparison's frozen inputs."
        raise daily.BacktestError(detail, 409) from None
    if verified != result:
        raise daily.BacktestError("The comparison ledger differs from replay of its frozen inputs.", 409)
    return {"id": key, "created_at": created, "input": context, "fingerprint": digest, "result": result}


def dispatch(store, path, request):
    if path == "/api/research-compare-state" and not request:
        return state(store)
    if path == "/api/research-compare-run":
        return run(store, request)
    if path == "/api/research-compare-report" and set(request) == {"id"}:
        return view(store, request["id"])
    raise daily.BacktestError("Unknown strategy comparison action or fields.")
