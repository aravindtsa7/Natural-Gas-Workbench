"""Demand-driven, durable simulated execution on one frozen Dhan snapshot."""

import datetime as dt
import json
from contextlib import closing
from decimal import Decimal

import dhan_chart
import research_backtest as daily
import strategy_compare as compare


START_FIELDS = dhan_chart.CONTRACT_FIELDS | {"session_id", "session", "strategy", "cutoff", "round_trip_fee",
                                             "slippage_per_fill", "loss_limit"}
TERMINAL = {"completed", "stopped", "blocked"}
COMMANDS = {"resume", "pause", "step", "tick", "stop"}
RISK_RULE = ("Check the projected round-trip cost at each attempted entry and realized net after the cutoff exit. "
             "Reaching the loss limit cancels pending entries and blocks new ones. It never provides an exit price or guarantees a cap.")


def init(db):
    db.executescript("""
        create table if not exists research_paper_replays (
            id integer primary key,
            created_at text not null,
            metadata text not null,
            input_bars text not null,
            input_hash text not null,
            plan text not null,
            plan_hash text not null,
            state text not null
        );
        create table if not exists research_paper_events (
            replay_id integer not null references research_paper_replays(id),
            revision integer not null,
            command text not null,
            events text not null,
            primary key(replay_id, revision)
        );
    """)


def starting_state():
    return {"status": "paused", "revision": 0, "cursor": 0, "clock": None, "pending": None, "position": None,
            "trades": [], "signal": None, "entry": None, "risk_trigger": None, "parity": None}


def decision(kind, timestamp, reason, **data):
    return {"kind": kind, "at": timestamp, "reason": reason, **data}


def cancel_pending(state, reason):
    if state["pending"] is None:
        return []
    state["pending"] = None
    return [decision("entry_cancelled", state["clock"], reason)]


def block(state, reason):
    state["status"] = "blocked"
    return cancel_pending(state, reason) + [decision("blocked", state["clock"], reason)]


def cutoff_time(inputs):
    return f"{inputs['metadata']['session']}T{inputs['plan']['settings']['cutoff']}:00+05:30"


def market_event(inputs, seq):
    index, is_close = divmod(seq, 2)
    ts, opening, high, low, close, _ = inputs["rows"][index]
    instant = dt.datetime.fromisoformat(ts)
    at = (instant + daily.MINUTE if is_close else instant).isoformat()
    meta = inputs["metadata"]
    return {"seq": seq, "source": meta["source"], "contract": meta["contract"], "session": meta["session"],
            "phase": "close" if is_close else "open", "at": at, "candle": instant.isoformat(),
            "price": [opening, high, low, close] if is_close else opening}


def hit_limit(state, inputs, net, phase):
    if state["risk_trigger"] is not None or Decimal(net) > -Decimal(inputs["plan"]["risk"]["loss_limit"]):
        return []
    detail = ("Projected round-trip costs reach the session loss limit. Entry blocked." if phase == "entry_costs" else
              "Realized net reached the session loss limit. Further entries are blocked.")
    event = decision("loss_gate", state["clock"], detail, net_per_unit=str(net), phase=phase)
    state["risk_trigger"] = event
    return [event] + cancel_pending(state, detail)


def enter(state, inputs, event):
    if state["risk_trigger"]:
        return cancel_pending(state, "The session loss gate blocks the pending entry.")
    pending = state["pending"]
    if pending["signal_completed"] != event["at"] or event["at"] >= cutoff_time(inputs):
        return block(state, "The pending signal cannot fill at a contiguous open strictly before cutoff.")
    settings = inputs["plan"]["settings"]
    opening, fee, slip = map(Decimal, (event["price"], settings["round_trip_fee"], settings["slippage_per_fill"]))
    blocked = hit_limit(state, inputs, -(fee + slip * 2), "entry_costs")
    if blocked:
        return blocked
    fill = {"entry_time": event["at"], "entry_bar_open": str(opening), "modeled_entry": str(daily.modeled_buy(opening, slip))}
    state.update(entry=fill, position={**pending, **fill}, pending=None)
    return [decision("buy", event["at"], "Next contiguous open after the completed signal.", fill=fill)]


def parity(state, inputs):
    if state["risk_trigger"]:
        return {"status": "risk_gate", "reason": "The replay triggered its paper loss gate."}
    plan, metadata = inputs["plan"], inputs["metadata"]
    results, failures = compare.evaluate_strategies({**metadata, "strategies": [plan["strategy"]], "settings": plan["settings"]},
                                                     {"metadata": metadata, "bars": inputs["rows"]}, metadata["session"])
    if failures:
        return {"status": "mismatch", "reason": failures[0]["reason"]}
    expected = results[plan["strategy"]["id"]]["trades"]
    signal, entry = None, None
    if expected:
        trade = expected[0]
        signal = {k: v for k, v in trade.items() if k.startswith("signal_") or k in {
            "breakout_level", "opening_range_high", "previous_range_low"}}
        entry = {k: trade[k] for k in ("entry_time", "entry_bar_open", "modeled_entry")}
    matched = (state["signal"], state["entry"], state["trades"]) == (signal, entry, expected)
    return {"status": "matched" if matched else "mismatch", "trades": len(expected),
            "backtest_ledger_hash": daily.fingerprint(inputs["input_hash"], daily.encode(expected)),
            "reason": ("Every completed signal, modeled entry, exit and cost matches the frozen backtest ledger." if matched else
                       "The replay signal, fill or cost differs from the frozen backtest ledger.")}


def finish(state, inputs, event):
    events = cancel_pending(state, "The scheduled cutoff blocks new entries.")
    if state["position"] is not None:
        position = state["position"]
        try:
            amounts = daily.trade_costs(Decimal(position["entry_bar_open"]), Decimal(event["price"]), inputs["plan"]["settings"])
        except daily.BacktestError as exc:
            return events + block(state, f"Cutoff exit unavailable. {exc}")
        trade = {**position, "exit_time": event["at"], "exit_bar_open": str(Decimal(event["price"])), **amounts}
        state["trades"].append(trade)
        state["position"] = None
        events.append(decision("sell", event["at"], "Scheduled exit at the cutoff open.", trade=trade))
        events.extend(hit_limit(state, inputs, trade["net_per_unit"], "realized"))
    state["status"] = "completed"
    state["parity"] = parity(state, inputs)
    return events + [decision("completed", event["at"], state["parity"]["reason"])]


def on_close(state, inputs, event, i):
    if state["risk_trigger"]:
        reason = "Session loss gate blocks new entries."
    elif state["position"] or state["trades"]:
        reason = "Only one long entry is permitted in this session."
    elif i >= inputs["plan"]["cutoff_index"] - 1:
        reason = "The next open is at or after cutoff."
    else:
        plan = inputs["plan"]
        times = [dt.datetime.fromisoformat(row[0]) for row in inputs["rows"][:i + 1]]
        # Opening-range eligibility was checked at start. Before the configured start the rule cannot signal.
        params = plan["strategy"]["parameters"]
        if params.get("session_start") and event["candle"][11:16] < params["session_start"]:
            return [decision("no_signal", event["at"], "Waiting for the configured opening range.")]
        rule = compare.strategy_rule(plan["strategy"], times, plan["cutoff_index"], inputs["metadata"]["session"],
                                     total_bars=len(inputs["rows"]))
        if i < rule.first_signal:
            return [decision("no_signal", event["at"], "Waiting for the required completed candles.")]
        prices = [tuple(map(Decimal, row[1:5])) for row in inputs["rows"][:i + 1]]
        level = daily.signal_at(rule, prices, i, plan["cutoff_index"])
        if level is not None:
            signal = daily.signal_fields(rule, times[i], prices[i][3], level)
            state.update(signal=signal, pending=signal)
            return [decision("signal", event["at"], "Completed candle met the frozen rule. Waiting for the next open.", signal=signal)]
        reason = "Completed candle did not meet the frozen rule."
    return [decision("no_signal", event["at"], reason)]


def apply_event(state, inputs, event):
    """Accept only the next frozen event, or an identical delivery already processed."""
    if state["status"] in TERMINAL:
        return []
    meta = inputs["metadata"]
    if not isinstance(event, dict) or any(event.get(k) != meta[k] for k in ("contract", "source", "session")):
        return block(state, "Event contract, session or source does not match the frozen snapshot.")
    seq, cursor = event.get("seq"), state["cursor"]
    if type(seq) is not int or seq < 0 or seq > cursor:
        return block(state, "Missing or out-of-order event. Continuity check failed.")
    if seq >= len(inputs["rows"]) * 2:
        return block(state, "The expected input event is missing from the frozen snapshot.")
    expected = market_event(inputs, seq)
    if event != expected:
        detail = ("Conflicting duplicate input event." if seq < cursor else
                  "Stale or out-of-order simulated timestamp." if event.get("at") != expected["at"] else
                  "Input event conflicts with the frozen snapshot.")
        return block(state, detail)
    if seq < cursor:
        return []
    if state["clock"] is not None:
        current, previous = map(dt.datetime.fromisoformat, (event["at"], state["clock"]))
        delta = daily.MINUTE if event["phase"] == "close" else dt.timedelta()
        if current - previous != delta:
            return block(state, "Simulated time is stale or discontinuous. Entry blocked.")
    state.update(cursor=cursor + 1, clock=event["at"])
    opening = event["phase"] == "open"
    events = [decision("bar_open" if opening else "bar_close", event["at"],
                       "Only the open price is available." if opening else "Completed OHLC is available.",
                       seq=seq, candle=event["candle"], price=event["price"])]
    if opening:
        if event["at"] == cutoff_time(inputs):
            return events + finish(state, inputs, event)
        return events + (enter(state, inputs, event) if state["pending"] else [])
    return events + on_close(state, inputs, event, seq // 2)


def apply_command(state, inputs, command):
    status = state["status"]
    if command in {"step", "tick"}:
        required = "paused" if command == "step" else "running"
        if status != required:
            raise daily.BacktestError(f"Replay must be {required} for this action.", 409)
        seq = state["cursor"]
        if seq >= len(inputs["rows"]) * 2:
            return block(state, "The expected input event is missing from the frozen snapshot.")
        return apply_event(state, inputs, market_event(inputs, seq))
    if command == "stop" and status not in TERMINAL:
        state["status"] = "stopped"
        reason = ("Stopped with an unresolved simulated position. No exit was modeled." if state["position"] else
                  "Stopped. New entries and further events are blocked.")
        return cancel_pending(state, reason) + [decision("stop", state["clock"], reason)]
    if (command, status) in {("pause", "running"), ("resume", "paused")}:
        state["status"] = "paused" if command == "pause" else "running"
        return [decision(command, state["clock"], "Replay paused." if command == "pause" else "Replay resumed.")]
    raise daily.BacktestError("This action is unavailable for the replay's current state.", 409)


def read(db, key):
    record = db.execute("select created_at,metadata,input_bars,input_hash,plan,plan_hash,state "
                        "from research_paper_replays where id=?", (key,)).fetchone()
    if record is None:
        raise daily.BacktestError("This paper replay is not saved.", 404)
    created, metadata, rows, input_hash, plan, plan_hash, state = record
    if daily.fingerprint(metadata, rows) != input_hash or daily.fingerprint(input_hash, plan) != plan_hash:
        raise daily.BacktestError("The frozen paper replay failed its input or plan hash check.", 409)
    return {"id": key, "created_at": created, "metadata": json.loads(metadata), "rows": json.loads(rows),
            "input_hash": input_hash, "plan": json.loads(plan), "plan_hash": plan_hash}, json.loads(state)


def present(db, inputs, state, *, verified=False):
    recent = db.execute("select events from research_paper_events where replay_id=? order by revision desc limit 16",
                        (inputs["id"],)).fetchall()
    events = [event for row, in reversed(recent) for event in json.loads(row)]
    return {**{k: v for k, v in inputs.items() if k != "rows"}, "state": state, "events": events, "verified": verified}


def state(store):
    sessions = daily.state(store)["sessions"]
    with closing(store.db()) as db:
        records = db.execute("select id,metadata,state from research_paper_replays order by id desc").fetchall()
    return {"sessions": sessions, "replays": [{"id": key, "input": json.loads(meta), "status": json.loads(status)["status"]}
                                              for key, meta, status in records]}


def start(store, request):
    if set(request) != START_FIELDS:
        raise daily.BacktestError("Choose one exact saved session, strategy version, cutoff, costs and session loss limit.")
    contract = dhan_chart.contract_from_fields(request).details()
    session = dhan_chart.iso_date(request["session"]).isoformat()
    key = daily.checked_id(request["session_id"], "saved Dhan session")
    metadata, rows = daily.read_snapshot(store, key)
    if metadata["contract"] != contract or metadata["session"] != session:
        raise daily.BacktestError("The exact contract or date does not match the saved session.", 409)
    settings = daily.execution_settings(request)
    strategy, = compare.strategy_configs([request["strategy"]], settings["cutoff"])
    limit = daily.cost(request["loss_limit"], "session loss limit")
    if Decimal(limit) <= 0:
        raise daily.BacktestError("Enter a positive session loss limit per price unit.")
    times, _ = daily.validate_bars(metadata, rows)
    cutoff = daily.find_cutoff(times, daily.day_settings(settings, session))
    compare.strategy_rule(strategy, times, cutoff, session)
    plan = {"strategy": strategy, "settings": settings, "risk": {"loss_limit": limit, "rule": RISK_RULE},
            "session_id": key, "cutoff_index": cutoff, "fill_model": compare.FILL_MODEL, "mode": "PAPER / SIMULATED",
            "purpose": "Historical engineering simulation. Research validation: INSUFFICIENT DATA for Dec 10–11, 2026."}
    encoded_meta, encoded_rows, encoded_plan = map(daily.encode, (metadata, rows, plan))
    input_hash = daily.fingerprint(encoded_meta, encoded_rows)
    plan_hash = daily.fingerprint(input_hash, encoded_plan)
    created = dt.datetime.now(daily.IST).isoformat(timespec="seconds")
    initial = starting_state()
    with closing(store.db()) as db, db:
        replay_id = db.execute("insert into research_paper_replays(created_at,metadata,input_bars,input_hash,plan,plan_hash,state) "
                               "values (?,?,?,?,?,?,?)", (created, encoded_meta, encoded_rows, input_hash,
                                                          encoded_plan, plan_hash, daily.encode(initial))).lastrowid
        return present(db, {"id": replay_id, "created_at": created, "metadata": metadata, "input_hash": input_hash,
                            "plan": plan, "plan_hash": plan_hash}, initial)


def control(store, request):
    command, revision = request["command"], request["revision"]
    if not isinstance(command, str) or command not in COMMANDS or type(revision) is not int or not 0 <= revision < 2**63 - 1:
        raise daily.BacktestError("Choose a valid replay action and event revision.")
    key = daily.checked_id(request["id"], "saved paper replay")
    with closing(store.db()) as db, db:
        db.execute("begin immediate")
        inputs, state = read(db, key)
        status, current = state["status"], state["revision"]
        if ((command == "stop" and status in TERMINAL) or (command == "pause" and status == "paused") or
                (command == "resume" and status == "running")):
            return present(db, inputs, state)
        if revision != current and command != "stop":
            previous = db.execute("select command from research_paper_events where replay_id=? and revision=?",
                                  (key, revision + 1)).fetchone()
            if previous == (command,):
                return present(db, inputs, state)
            raise daily.BacktestError("Replay moved in another request. Reopen the saved replay before continuing.", 409)
        events = apply_command(state, inputs, command)
        state["revision"] = current + 1
        db.execute("insert into research_paper_events(replay_id,revision,command,events) values (?,?,?,?)",
                   (key, state["revision"], command, daily.encode(events)))
        db.execute("update research_paper_replays set state=? where id=?", (daily.encode(state), key))
        return present(db, inputs, state)


def view(store, run_id):
    key = daily.checked_id(run_id, "saved paper replay")
    with closing(store.db()) as db, db:
        db.execute("begin")
        inputs, saved = read(db, key)
        expected = starting_state()
        journal = db.execute("select revision,command,events from research_paper_events where replay_id=? order by revision", (key,))
        try:
            for seq, command, events in journal:
                if seq != expected["revision"] + 1 or apply_command(expected, inputs, command) != json.loads(events):
                    raise ValueError("Inconsistent event history")
                expected["revision"] = seq
        except (ValueError, KeyError, TypeError, IndexError):
            raise daily.BacktestError("The saved paper event journal differs from verified replay.", 409) from None
        if expected != saved:
            raise daily.BacktestError("The saved paper cursor, position or ledger differs from verified replay.", 409)
        return present(db, inputs, saved, verified=True)


def dispatch(store, path, request):
    action = path.removeprefix("/api/research-paper-")
    if action == "state" and not request:
        return state(store)
    if action == "start":
        return start(store, request)
    if action == "view" and set(request) == {"id"}:
        return view(store, request["id"])
    if action == "control" and set(request) == {"id", "command", "revision"}:
        return control(store, request)
    raise daily.BacktestError("Unknown paper replay action or fields.")
