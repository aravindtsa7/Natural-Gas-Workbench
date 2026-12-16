"""Frozen chronological validation of one saved option strategy."""

import datetime as dt
import json
from contextlib import closing
from decimal import Decimal

import dhan_chart
import multi_session_research as multi
import research_backtest as daily
import strategy_compare as compare


ENGINEERING = {"2026-12-10", "2026-12-11"}
ELIGIBILITY = {
    "version": "Chronological holdout v1",
    "bars": "Exact saved Dhan NATGASMINI 1-minute prices. Completed IST sessions through expiry with contiguous, valid bars and the exact cutoff candle.",
    "exposure": "Holdout excludes the Dec 10–11 engineering sessions, declared dates, and dates used in recorded development, validation or saved research reports. Review exposure again at evaluation.",
    "scenarios": "Both scenarios use identical signals and dates. Exclude a date from both if either scenario cannot model its fills.",
}
PREVIEW_FIELDS = dhan_chart.CONTRACT_FIELDS | {"development", "cutoff", "round_trip_fee", "slippage_per_fill", "strategy"}
PLAN_FIELDS = PREVIEW_FIELDS | {"holdout", "stress", "thresholds", "mode", "attested", "seen_dates"}
WINDOW_FIELDS = {"start", "end", "min_days", "min_trades"}
THRESHOLD_FIELDS = {"min_base_net", "min_stress_net", "max_drawdown", "max_losing_streak"}
COST_FIELDS = {"round_trip_fee", "slippage_per_fill"}


def init(db):
    db.executescript("""
        create table if not exists research_validation_plans (
            id integer primary key,
            created_at text not null,
            definition text not null,
            development_inputs text not null,
            plan_hash text not null
        );
        create table if not exists research_validation_reports (
            plan_id integer primary key references research_validation_plans(id),
            created_at text not null,
            holdout_inputs text not null,
            input_hash text not null,
            result text not null
        );
        create table if not exists research_validation_exposure (
            source text not null,
            contract text not null,
            session text not null,
            reason text not null,
            primary key(source,contract,session,reason)
        );
    """)


def window(values, today, label):
    if not isinstance(values, dict) or set(values) != WINDOW_FIELDS:
        raise daily.BacktestError(f"Enter {label} start, end, minimum eligible days and minimum closed trades.")
    start, end = (dhan_chart.iso_date(values[key]) for key in ("start", "end"))
    if start > end or end >= today:
        raise daily.BacktestError(f"Choose an ordered {label} window of completed IST dates before today.")
    if any(type(values[k]) is not int or values[k] < 1 for k in ("min_days", "min_trades")):
        raise daily.BacktestError(f"Enter positive minimum eligible days and closed trades for {label}.")
    return values.copy()


def development_settings(request, today):
    contract = dhan_chart.contract_from_fields(request)
    base = daily.execution_settings(request)
    strategies = compare.strategy_configs([request["strategy"]], base["cutoff"])
    return contract, {"contract": contract.details(), "source": dhan_chart.SOURCE, "interval_minutes": 1,
                      "development": window(request["development"], today, "development"),
                      "strategies": strategies, "settings": base}


def plan_settings(request, today):
    contract, plan = development_settings(request, today)
    holdout = window(request["holdout"], today, "holdout")
    if plan["development"]["end"] >= holdout["start"]:
        raise daily.BacktestError("The holdout must start after the development window ends.")
    stress = request["stress"]
    if not isinstance(stress, dict) or set(stress) != COST_FIELDS:
        raise daily.BacktestError("Enter an explicit stressed round-trip fee and slippage per fill.")
    stress = daily.execution_settings({**stress, "cutoff": plan["settings"]["cutoff"]})
    differences = [Decimal(stress[k]).compare(Decimal(plan["settings"][k])) for k in COST_FIELDS]
    if min(differences) < 0 or max(differences) <= 0:
        raise daily.BacktestError("Stress must increase at least one cost and keep both costs at or above base.")
    thresholds = request["thresholds"]
    if not isinstance(thresholds, dict) or set(thresholds) != THRESHOLD_FIELDS:
        raise daily.BacktestError("Enter base and stress net thresholds, maximum drawdown and maximum losing streak.")
    thresholds = thresholds.copy()
    for key in ("min_base_net", "min_stress_net"):
        value = thresholds[key]
        negative = isinstance(value, str) and value.startswith("-")
        magnitude = daily.cost(value[1:] if negative else value, "minimum net threshold")
        thresholds[key] = "-" + magnitude if negative and magnitude != "0" else magnitude
    thresholds["max_drawdown"] = daily.cost(thresholds["max_drawdown"], "maximum drawdown threshold")
    if type(thresholds["max_losing_streak"]) is not int or thresholds["max_losing_streak"] < 0:
        raise daily.BacktestError("Enter a non-negative maximum number of consecutive losing trades.")
    mode = request["mode"]
    if mode not in ("fresh", "exploratory") or request["attested"] is not True:
        raise daily.BacktestError("Choose a plan type and confirm you declared dates you already used or viewed.")
    seen = request["seen_dates"]
    if not isinstance(seen, list):
        raise daily.BacktestError("Enter previously viewed IST dates as a list.")
    seen = sorted({dhan_chart.iso_date(d).isoformat() for d in seen})
    plan.update(holdout=holdout, stress=stress, thresholds=thresholds, mode=mode, declared_seen_dates=seen,
                exposure_attested=True, fill_model=compare.FILL_MODEL, eligibility=ELIGIBILITY)
    return contract, plan


def days_in(period):
    start, end = map(dt.date.fromisoformat, (period["start"], period["end"]))
    return [(start + dt.timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]


def inputs(db, contract, period, today, seen, *, require_contract=True):
    records = multi.snapshot_records(db, contract, period["start"], period["end"], today,
                                    require_contract=require_contract)
    snapshots = {}
    for record in records:
        date = record[5]
        if date in seen or date > contract.expiry:
            continue
        # The shared price validator accepts the original six fields. The last field is deliberately null.
        bars = db.execute("select timestamp,open,high,low,close,null from dhan_minute_bars "
                          "where session_id=? order by timestamp", (record[0],)).fetchall()
        snapshots[date] = {"metadata": daily.snapshot_metadata(record), "prices": bars}
    return {"snapshots": snapshots, "seen": seen}


def record_exposure(db, plan, dates, reason):
    key = daily.encode(plan["contract"])
    db.executemany("insert or ignore into research_validation_exposure(source,contract,session,reason) values (?,?,?,?)",
                   ((plan["source"], key, date, reason) for date in dates))


def exposure_records(db, plan):
    p = plan["holdout"]
    return db.execute("select session,reason from research_validation_exposure where source=? and contract=? "
                      "and session between ? and ? order by session,reason",
                      (plan["source"], daily.encode(plan["contract"]), p["start"], p["end"])).fetchall()


def holdout_exposures(db, plan):
    dates = set(days_in(plan["holdout"]))
    seen = {}

    def add(date, reason):
        if date in dates:
            seen.setdefault(date, set()).add(reason)

    for date in ENGINEERING:
        add(date, "Already seen Dec 10–11 engineering session.")
    for date, reason in exposure_records(db, plan):
        add(date, reason)
    # Derive prior exposures from saved report metadata and hashes. Never read their candle payloads.
    for table, label in (("research_backtest_runs", "Saved Research Backtest"),
                         ("research_multi_session_runs", "Saved Multi-session Research"),
                         ("research_strategy_comparisons", "Saved Strategy Lab comparison")):
        for metadata, result in db.execute(f"select input_metadata,result from {table}"):
            context = json.loads(metadata)
            if any(context.get(k) != plan[k] for k in ("contract", "source", "interval_minutes")):
                continue
            if table == "research_backtest_runs":
                used = [context["session"]]
            elif table == "research_multi_session_runs":
                used = [d["session"] for d in json.loads(result)["days"] if d["input_hash"]]
            else:
                used = [d for d, digest in json.loads(result)["snapshot_hashes"].items() if digest]
            for date in used:
                add(date, label + " used this session.")
    return {date: sorted(reasons) for date, reasons in sorted(seen.items())}


def price_day(plan, date, snapshot, stress):
    results, failures = compare.evaluate_strategies(plan, {"metadata": snapshot["metadata"], "bars": snapshot["prices"]}, date)
    if failures:
        return {}, [x["reason"] for x in failures]
    base = results[plan["strategies"][0]["id"]]
    if not stress:
        return {"base": base}, []
    try:
        trades = [{**t, **daily.trade_costs(Decimal(t["entry_bar_open"]), Decimal(t["exit_bar_open"]), plan["stress"])}
                  for t in base["trades"]]
    except daily.BacktestError as exc:
        return {}, [f"Stress scenario: {exc}"]
    return {"base": base, "stress": {**base, "trades": trades}}, []


def summarize(series):
    result = multi.summarize(series)
    streak = longest = 0
    for day in result["days"]:
        for trade in day["trades"]:
            streak = streak + 1 if Decimal(trade["net_per_unit"]) < 0 else 0
            longest = max(streak, longest)
        day["losing_streak"] = None if day["status"] == "skipped" else streak
    result["summary"]["longest_losing_streak"] = longest if result["summary"]["usable_sessions"] else None
    return result


def analyze(plan, period, frozen, *, stress):
    series = {key: [] for key in (("base", "stress") if stress else ("base",))}
    coverage = []
    for date in days_in(period):
        snapshot = frozen["snapshots"].get(date)
        reasons = frozen["seen"].get(date, [])
        summary = None
        if not reasons:
            if date > plan["contract"]["expiry"]:
                reasons = ["Date is after the selected contract's expiry."]
            elif snapshot is None:
                reasons = ["No saved snapshot for this exact contract and IST date."]
            else:
                results, reasons = price_day(plan, date, snapshot, stress)
                if not reasons:
                    summary = results["base"]["coverage"]
        digest = None if snapshot is None else daily.fingerprint(daily.encode(snapshot["metadata"]), daily.encode(snapshot["prices"]))
        coverage.append({"session": date, "reasons": reasons, "snapshot_hash": digest, "coverage": summary})
        for scenario, rows in series.items():
            if reasons:
                rows.append({"session": date, "status": "skipped", "trades": []})
            else:
                modeled = results[scenario]
                rows.append({"session": date, "status": "traded" if modeled["trades"] else "no_trade",
                             "trades": modeled["trades"]})
    return {"coverage": coverage, "scenarios": {key: summarize(rows) for key, rows in series.items()}}


def check(label, actual, bound, limit):
    return {"label": label, "actual": actual, "bound": bound, "limit": limit,
            "met": Decimal(actual) >= Decimal(limit) if bound == "at least" else Decimal(actual) <= Decimal(limit)}


def validation_result(plan, development, holdout):
    dev = analyze(plan, plan["development"], development, stress=True)
    held = analyze(plan, plan["holdout"], holdout, stress=True)
    sample = []
    for name, period, result in (("Development", plan["development"], dev), ("Fresh holdout", plan["holdout"], held)):
        summary = result["scenarios"]["base"]["summary"]
        sample.extend((check(name + " eligible days", summary["usable_sessions"], "at least", period["min_days"]),
                       check(name + " closed trades", summary["trade_count"], "at least", period["min_trades"])))
    performance = []
    if not all(c["met"] for c in sample):
        verdict = "INSUFFICIENT DATA"
        reason = "One or more frozen minimums for eligible days or closed trades were not met."
    else:
        limits = plan["thresholds"]
        for key, label in (("base", "Base"), ("stress", "Stress")):
            s = held["scenarios"][key]["summary"]
            performance.extend((check(label + " net per price unit", s["net_per_unit"], "at least", limits[f"min_{key}_net"]),
                                check(label + " max drawdown per price unit", s["max_drawdown_per_unit"], "at most", limits["max_drawdown"]),
                                check(label + " longest losing streak", s["longest_losing_streak"], "at most", limits["max_losing_streak"])))
        passed = all(c["met"] for c in performance)
        verdict = "PASS" if passed else "FAIL"
        reason = "All frozen thresholds passed." if passed else "At least one frozen holdout threshold failed."
    return {"development": dev, "holdout": held, "sample_checks": sample, "performance_checks": performance,
            "verdict": verdict, "reason": reason}


def state(store):
    today = dhan_chart.today_ist()
    with closing(store.db()) as db:
        contracts = multi.saved_contracts(db, today)
        rows = db.execute("select p.id,p.definition,r.plan_id from research_validation_plans p "
                          "left join research_validation_reports r on p.id=r.plan_id order by p.id desc").fetchall()
    return {"contracts": contracts, "latest_date": (today - dt.timedelta(days=1)).isoformat(),
            "plans": [{"id": key, "plan": json.loads(plan), "has_report": report is not None}
                      for key, plan, report in rows]}


def preview(store, request):
    if set(request) != PREVIEW_FIELDS:
        raise daily.BacktestError("Choose one exact contract, development window, strategy, cutoff and base costs.")
    today = dhan_chart.today_ist()
    contract, plan = development_settings(request, today)
    with closing(store.db()) as db, db:
        db.execute("begin immediate")
        development = inputs(db, contract, plan["development"], today, {})
        result = analyze(plan, plan["development"], development, stress=False)
        record_exposure(db, plan, development["snapshots"], "Viewed in a development preview.")
    return {"input": plan, **result}


def freeze(store, request):
    if set(request) != PLAN_FIELDS:
        raise daily.BacktestError("Complete all validation plan settings before freezing.")
    today = dhan_chart.today_ist()
    contract, plan = plan_settings(request, today)
    with closing(store.db()) as db, db:
        db.execute("begin immediate")
        if plan["mode"] == "fresh" and any(reason == "Previously evaluated holdout session." for _, reason in exposure_records(db, plan)):
            raise daily.BacktestError("This range overlaps a previously evaluated holdout. Choose an Exploratory plan or different holdout dates.", 409)
        dev = inputs(db, contract, plan["development"], today, {})
        record_exposure(db, plan, dev["snapshots"], "Used in a frozen development window.")
        record_exposure(db, plan, plan["declared_seen_dates"], "Declared as previously viewed or used.")
        definition, development = daily.encode(plan), daily.encode(dev)
        digest = daily.fingerprint(definition, development)
        created = dt.datetime.now(daily.IST).isoformat(timespec="seconds")
        key = db.execute("insert into research_validation_plans(created_at,definition,development_inputs,plan_hash) values (?,?,?,?)",
                         (created, definition, development, digest)).lastrowid
    return plan_view(store, key)


def read_plan(db, key):
    row = db.execute("select created_at,definition,development_inputs,plan_hash from research_validation_plans where id=?", (key,)).fetchone()
    if row is None:
        raise daily.BacktestError("This validation plan is not saved.", 404)
    created, definition, inputs_json, digest = row
    if daily.fingerprint(definition, inputs_json) != digest:
        raise daily.BacktestError("The frozen validation plan failed its hash check.", 409)
    plan, development = map(json.loads, (definition, inputs_json))
    configs = compare.strategy_configs([{"id": s["id"], "parameters": s["parameters"]} for s in plan["strategies"]],
                                       plan["settings"]["cutoff"])
    if plan["eligibility"] != ELIGIBILITY or plan["fill_model"] != compare.FILL_MODEL or configs != plan["strategies"]:
        raise daily.BacktestError("The validation plan's frozen rules or strategy version are unsupported.", 409)
    return {"id": key, "created_at": created, "plan_hash": digest, "plan": plan}, development


def plan_view(store, plan_id):
    key = daily.checked_id(plan_id, "saved validation plan")
    with closing(store.db()) as db:
        record, _ = read_plan(db, key)
        record["has_report"] = db.execute("select 1 from research_validation_reports where plan_id=?", (key,)).fetchone() is not None
    return record


def evaluate(store, plan_id):
    key = daily.checked_id(plan_id, "saved validation plan")
    with closing(store.db()) as db, db:
        db.execute("begin immediate")
        record, dev = read_plan(db, key)
        if db.execute("select 1 from research_validation_reports where plan_id=?", (key,)).fetchone() is None:
            plan = record["plan"]
            contract = dhan_chart.contract_from_fields(plan["contract"])
            frozen = inputs(db, contract, plan["holdout"], dhan_chart.today_ist(), holdout_exposures(db, plan),
                            require_contract=False)
            result = validation_result(plan, dev, frozen)
            encoded = daily.encode(frozen)
            digest = daily.fingerprint(record["plan_hash"], encoded)
            created = dt.datetime.now(daily.IST).isoformat(timespec="seconds")
            db.execute("insert into research_validation_reports(plan_id,created_at,holdout_inputs,input_hash,result) values (?,?,?,?,?)",
                       (key, created, encoded, digest, daily.encode(result)))
            record_exposure(db, plan, frozen["snapshots"], "Previously evaluated holdout session.")
    return report_view(store, key)


def report_view(store, plan_id):
    key = daily.checked_id(plan_id, "saved validation plan")
    with closing(store.db()) as db:
        record, dev = read_plan(db, key)
        row = db.execute("select created_at,holdout_inputs,input_hash,result from research_validation_reports where plan_id=?", (key,)).fetchone()
    if row is None:
        raise daily.BacktestError("This validation report is not saved.", 404)
    created, inputs_json, digest, result_json = row
    if daily.fingerprint(record["plan_hash"], inputs_json) != digest:
        raise daily.BacktestError("The frozen holdout inputs failed their hash check.", 409)
    holdout, result = map(json.loads, (inputs_json, result_json))
    if validation_result(record["plan"], dev, holdout) != result:
        raise daily.BacktestError("The saved validation verdict or ledger differs from replay.", 409)
    return {**record, "reported_at": created, "input_hash": digest, "result": result}


def dispatch(store, path, request):
    action = path.removeprefix("/api/research-validation-")
    if action == "state" and not request:
        return state(store)
    if action == "preview":
        return preview(store, request)
    if action == "freeze":
        return freeze(store, request)
    if set(request) == {"id"}:
        readers = {"plan": plan_view, "evaluate": evaluate, "report": report_view}
        if action in readers:
            return readers[action](store, request["id"])
    raise daily.BacktestError("Unknown research validation action or fields.")
