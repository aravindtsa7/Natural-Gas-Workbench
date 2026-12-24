"""Live-data observations and modeled paper positions, isolated from historical replay."""

import datetime as dt
import json
import math
import sqlite3
import threading
import time
import uuid
from collections import OrderedDict
from contextlib import closing
from copy import deepcopy
from decimal import Decimal

from acceptance_db import AcceptanceDatabase, IsolationError
import dhan_auth
import dhan_chart
import dhan_live_feed as wire
import live_candles as candles
import live_history_paper as experiment
import live_risk as risk
import paper_replay as paper
import research_backtest as daily
import strategy_compare as compare


MODE = "PAPER ONLY / UNVALIDATED STRATEGY"
POLICY = {
    "version": "Observed ticker price v1",
    "bars": "Observed Dhan trades grouped by IST minute. Drop the first minute after startup or any continuity reset.",
    "entry": "A timely first observation of the next minute confirms the completed signal. Use a subsequent, distinct timely observation in that minute for the modeled buy.",
    "exit": "Use the first timely observed trade in the configured cutoff minute with observed continuity. Otherwise the simulated long remains unresolved.",
    "limits": "Observed trade prices carry no bid/ask, sequence, exchange-open, or full tick coverage guarantee.",
}
QUOTE_POLICY = {**POLICY, "version": "Observed REST last-trade price v1",
                "limits": "One-second minimum polling samples the latest trade and can miss intervening trades. "
                          "Top-of-book spread is audit evidence. Simulated fills use the timestamped last trade."}
FIELDS = dhan_chart.CONTRACT_FIELDS | {"strategy", "start", "end", "cutoff", "round_trip_fee", "slippage_per_fill",
                                      "loss_limit", "max_age", "observation_window", "confirmed"}
BACKOFF = (1, 2, 4, 8, 16)


def init(db):
    db.executescript("""
        create table if not exists research_live_paper_runs (
            id integer primary key, owner text not null, active integer not null,
            plan text not null, plan_hash text not null, checkpoint text not null
        );
        create unique index if not exists research_live_paper_one_active
            on research_live_paper_runs(active) where active=1;
        create table if not exists research_live_paper_audit (
            run_id integer not null references research_live_paper_runs(id),
            seq integer not null, record text not null, digest text not null,
            primary key(run_id,seq)
        );
    """)


class Clock:
    def now(self):
        return dt.datetime.now(daily.IST)

    def wait(self, stopped, seconds):
        return stopped.wait(seconds)

    def monotonic(self):
        return time.monotonic()


def settings(request, now, *, experimental=False):
    candle_source = request.get("candle_source", candles.OBSERVED)
    history_exec = candle_source == experiment.SOURCE
    options = {"transport", "candle_source", "diagnostics", "intrabar_risk"}
    if history_exec:
        options.add("experimental_confirmed")
    if set(request) - options != FIELDS or request["confirmed"] is not True:
        raise daily.BacktestError("Complete the setup and explicitly confirm the unvalidated paper start.")
    transport = request.get("transport", wire.WEBSOCKET)
    if transport not in (wire.WEBSOCKET, wire.REST_QUOTE):
        raise daily.BacktestError("Select WebSocket or REST Quote Poll.")
    diagnostics = request.get("diagnostics", False)
    if candle_source not in (candles.OBSERVED, candles.HISTORICAL, experiment.SOURCE) or type(diagnostics) is not bool:
        raise daily.BacktestError("Select a strategy candle source and a valid diagnostics setting.")
    if history_exec:
        if not experimental:
            raise daily.BacktestError("Experimental historical paper execution is disabled on this server.", 403)
        if transport != wire.WEBSOCKET or request.get("experimental_confirmed") is not True:
            raise daily.BacktestError("Confirm experimental historical paper execution explicitly and select WebSocket.")
    contract = dhan_chart.contract_from_fields(request)
    if contract.expiry < now.date().isoformat() or int(contract.security_id) > 0xffffffff:
        raise daily.BacktestError("Choose a currently active MCX option with a valid ticker security ID.")
    if transport == wire.REST_QUOTE and contract != wire.REST_CONTRACT:
        raise daily.BacktestError("REST Quote Poll requires NATGASMINI 375 CE, expiry 2026-12-23, security ID 586795.")
    execution = daily.execution_settings(request)
    start = daily.checked_minute(request["start"], "session start")
    end = daily.checked_minute(request["end"], "session end")
    cutoff = execution["cutoff"]
    if not start < cutoff < end or now.strftime("%H:%M") >= cutoff:
        raise daily.BacktestError("Set explicit IST session bounds and start the run before a cutoff strictly inside them.")
    strategy, = compare.strategy_configs([request["strategy"]], cutoff)
    if strategy["parameters"].get("session_start", start) < start:
        raise daily.BacktestError("Opening-range start must be within the configured session.")
    limit = daily.cost(request["loss_limit"], "session loss limit")
    age, window = request["max_age"], request["observation_window"]
    if Decimal(limit) <= 0 or type(age) is not int or not 1 <= age <= 120 or type(window) is not int or not 1 <= window <= 20:
        raise daily.BacktestError("Enter a positive loss limit, maximum trade age (1–120 seconds) and observation window (1–20 seconds).")
    plan = {"contract": contract.details(), "session": now.date().isoformat(), "mode": MODE,
            "source": "Dhan v2 MCX ticker", "strategy": strategy, "settings": execution, "policy": POLICY,
            "risk": {"loss_limit": limit, "rule": paper.RISK_RULE}, "start": start, "end": end,
            "max_age": age, "observation_window": window, "candle_source": candle_source, "diagnostics": diagnostics}
    if transport == wire.REST_QUOTE:
        plan.update(transport=transport, source="Dhan v2 MCX REST Quote Poll", policy=QUOTE_POLICY,
                    poll_interval_seconds=wire.QUOTE_INTERVAL)
    if candle_source in (candles.HISTORICAL, experiment.SOURCE):
        plan["policy"] = {**plan["policy"],
                          "bars": "Consecutive Dhan traded minutes after two consistent post-close reads. "
                                  "Missing or revised minutes break the window until eligible and stabilized.",
                          "entry": "Shadow only. Evaluate after minute close within the configured observation window, "
                                   "capped at five seconds. "
                                   "Repeated observations do not establish exchange finality."}
        plan["history_mode"] = "shadow"
        plan["history_signal_window_seconds"] = min(window, candles.HISTORY_MAX_SIGNAL_WINDOW_SECONDS)
        plan["history_poll_interval_seconds"] = candles.HISTORY_POLL_SECONDS
    if history_exec:
        plan.update(history_mode=experiment.MODE, historical_paper_policy=experiment.POLICY)
        plan["policy"].update(version=experiment.RAW_BASIS,
                              entry="Trade on subsequent WebSocket observations after committed historical signals.")
    risk_config = risk.parse_config(request.get("intrabar_risk"))
    if risk_config is not None:
        if candle_source == candles.HISTORICAL:
            raise daily.BacktestError("Intrabar exits require observed-trade paper positions. Historical candles are shadow only.")
        plan["intrabar_risk"] = {**risk.freeze(risk_config, dhan_chart.verified_tick_metadata(contract, now.date())),
                                 "admission_policy": risk.ADMISSION_POLICY}
    return contract, plan


def boundary(plan, value):
    return dt.datetime.fromisoformat(f"{plan['session']}T{value}:00+05:30")


class FreshTrades:
    """Keep execution timestamps and continuity independent of strategy candles."""

    def __init__(self, start, age):
        self.start, self.age = start, age
        self.highest = None
        self.seen = OrderedDict()
        self.reset()

    def reset(self):
        self.minute = None
        self.continuous = False

    def freshness(self, traded, received):
        if received < self.start or traded < self.start:
            return "before_start"
        if traded > received:
            return "future"
        if received - traded > self.age:
            return "stale"
        if candles.minute_of(traded) != candles.minute_of(received):
            return "cross_minute"
        return "fresh"

    def classify(self, tick, freshness):
        traded = tick.traded_at
        if self.highest and traded <= self.highest.traded_at:
            return "duplicate" if self.seen.get(traded) == tick.price else "timestamp_rejected"
        return "accepted" if freshness == "fresh" else freshness

    def accept(self, tick):
        self.highest = tick
        self.seen[tick.traded_at] = tick.price
        if len(self.seen) > 512:
            self.seen.popitem(last=False)


class Observations:
    def __init__(self, plan, now, *, decision_clock=None):
        self.plan = plan
        self.decision_clock = decision_clock
        self.start = boundary(plan, plan["start"])
        self.end = boundary(plan, plan["end"])
        self.cutoff = boundary(plan, plan["settings"]["cutoff"])
        self.window = dt.timedelta(seconds=plan["observation_window"])
        self.age = dt.timedelta(seconds=plan["max_age"])
        self.execution = FreshTrades(self.start, self.age)
        self.started_at = now
        self.checked_at = now
        self.sampled = candles.SampledCandles()
        self.history_execution = plan.get("history_mode") == experiment.MODE
        self.history = candles.HistoricalCandles() if self.history_execution or plan.get("candle_source") == candles.HISTORICAL else None
        self.history_window = dt.timedelta(seconds=plan["history_signal_window_seconds"]) if self.history else None
        self.history_reference = None
        self.history_response_id = self.observation_id = 0
        self.history_rejection = None
        self.coverage = (candles.Coverage(self.start, now)
                         if plan.get("diagnostics") and plan.get("transport") != wire.REST_QUOTE else None)
        self.history_missing = None
        self.connection_ticker = False
        self.last_latency = None
        self.risk_exit = None
        self.risk_clock_high = now
        self.risk_cutoff_seen = None
        self.state = {"active": True, "feed": "Resolving exact contract", "clock": now.isoformat(), "last_trade": None,
                      "pending": None, "position": None, "trades": [], "risk_trigger": None, "connected": False,
                      "transport": {"connections": 0, "packet_types": {}, "first_ticker": None, "last_ticker": None,
                                    "last_pong": None}}
        if plan.get("transport") == wire.REST_QUOTE:
            self.state["transport"] = {"quote_responses": 0, "last_quote": None}
        if self.history is not None:
            self.state["history"] = {"status": "Waiting for stabilized historical candles", "candles": 0,
                                     "latest": None, "latest_available_at": None, "invalidated_fill": False}
            if self.history_execution:
                self.state["history"].update(revised_inputs=[], signal_commit=None)
        if self.history_execution or "intrabar_risk" in plan:
            self.state["intrabar"] = {"status": "waiting", "generation": 0, "ready_after": None,
                                      "unresolved_reason": None, "cutoff_observed_at": None}

    def event(self, kind, reason, *, when=None, **fields):
        return paper.decision(kind, when.isoformat() if when is not None else self.state["clock"], reason, **fields)

    def reset(self, feed, reason, *, preserve_historical_pending=False):
        self.execution.reset()
        self.sampled.reset()
        if self.coverage:
            self.coverage.record("reset")
        self.state["feed"] = feed
        self.history_reference = None
        intrabar = self.state.get("intrabar")
        fields = {}
        if intrabar is not None:
            if self.state["active"]:
                intrabar["status"] = "suspended" if self.state["position"] else "waiting"
            disconnected = not self.state["connected"]
            if disconnected:
                intrabar["ready_after"] = None
            fields.update(risk_disconnected=disconnected, risk_terminal=not self.state["active"])
        cancelled = [] if preserve_historical_pending else paper.cancel_pending(self.state, reason)
        return cancelled + [self.event("feed", reason, **fields)]

    def finish(self, feed, reason):
        self.state.update(active=False, connected=False)
        risk.unresolved(self.state, reason)
        return self.coverage_events(dt.datetime.fromisoformat(self.state["clock"])) + self.reset(feed, reason)

    def risk_epoch(self, boundary):
        intrabar = self.state.get("intrabar")
        if intrabar is None:
            return []
        intrabar["generation"] += 1
        intrabar["ready_after"] = boundary.isoformat()
        if self.state["position"] is not None and self.risk_cutoff_seen is None:
            intrabar["status"] = "recovering"
        return [self.event("risk_feed", "A new execution feed is available for fresh observations.",
                           generation=intrabar["generation"], ready_after=intrabar["ready_after"])]

    def coverage_events(self, now):
        if not self.coverage:
            return []
        return [self.event("sampled_minute", "Sampled WebSocket minute coverage.", **row)
                for row in self.coverage.closed(now, self.cutoff)]

    def connected(self, now):
        events = self.check(now)
        if not self.state["active"]:
            return events
        self.connection_ticker = False
        self.last_latency = None
        self.state["connected"] = True
        transport = self.state["transport"]
        transport["connections"] += 1
        transport["last_pong"] = None
        events.extend(self.reset("Warming up", "WebSocket opened and exact ticker subscription sent. Waiting for matching fresh observations."))
        events.extend(self.risk_epoch(now))
        events.append(self.event("subscription_sent", "Socket open and ticker subscription sent. A matching ticker is still required.",
                                 connection=transport["connections"], segment=wire.SEGMENT,
                                 security_id=self.plan["contract"]["security_id"], request_code=15))
        return events

    def sample_pong(self, latency, now):
        if (not self.state["connected"] or not self.state["active"] or not isinstance(latency, (int, float)) or
                not math.isfinite(latency) or latency <= 0 or latency == self.last_latency):
            return []
        self.last_latency = latency
        evidence = {"sampled_at": now.isoformat(), "rtt_microseconds": round(latency * 1_000_000)}
        self.state["transport"]["last_pong"] = evidence
        return [paper.decision("heartbeat_sample", now.isoformat(), "WebSocket client measured a ping/pong response.", **evidence)]

    def packet(self, kind, tick, received):
        transport = self.state["transport"]
        counts = transport["packet_types"]
        first_type = kind not in counts
        counts[kind] = counts.get(kind, 0) + 1
        events = []
        if first_type:
            events.append(paper.decision("packet_type", received.isoformat(), "Recognized a Dhan feed packet.", packet_type=kind))
        if tick is not None:
            stamps = {"trade_at": tick.traded_at.isoformat(), "received_at": received.isoformat()}
            transport["first_ticker"] = transport["first_ticker"] or stamps
            transport["last_ticker"] = stamps
            if not self.connection_ticker:
                self.connection_ticker = True
                events.append(paper.decision("matching_ticker", received.isoformat(), "Received an exact-contract ticker after subscription.",
                                             connection=transport["connections"], **stamps))
        return events

    def receive_packets(self, packets, received, latency):
        events = []
        for code, tick in packets:
            if not self.state["active"]:
                break
            kind = {2: "ticker", 6: "previous_close", 7: "market_status"}[code]
            events.extend(self.packet(kind, tick, received))
            events.extend(self.observe(tick, received) if tick is not None else self.check(received, receipt=True))
        return events + self.sample_pong(latency, received)

    def quote(self, tick, spread, received, *, requested_at=None):
        if requested_at is not None and received < requested_at:
            return self.risk_clock(received, received=requested_at)
        events = self.check(received, receipt=True)
        if not self.state["active"]:
            return events
        if not self.state["connected"]:
            self.state["connected"] = True
            events.extend(self.reset("Warming up", "Exact REST quote received. Waiting for fresh trade observations."))
            if "intrabar" in self.state and requested_at is not None:
                events.extend(self.risk_epoch(requested_at))
        previous = self.execution.highest
        if tick is not None:
            events.extend(self.observe(tick, received))
        elif self.state["feed"] != "Stale data":
            events.extend(self.reset("Stale data", "REST quote lacks a usable last trade price or timestamp. Warm-up reset."))
        transport = self.state["transport"]
        transport["quote_responses"] += 1
        accepted = self.execution.highest is not previous
        evidence = {"received_at": received.isoformat(), "trade_at": tick.traded_at.isoformat() if tick else None,
                    "accepted_trade": accepted, "bid_ask_spread_price_units": spread}
        last = transport["last_quote"]
        transport["last_quote"] = evidence
        if accepted or last is None or last["bid_ask_spread_price_units"] != spread:
            events.insert(0, self.event("quote_sample", "Received an exact-contract REST quote snapshot.", **evidence))
        return events

    def risk_cutoff(self, now):
        if "intrabar" not in self.state or now < self.cutoff or self.risk_cutoff_seen is not None:
            return []
        self.risk_cutoff_seen = now
        self.state["intrabar"]["cutoff_observed_at"] = now.isoformat()
        if self.state["position"] is not None:
            self.state["intrabar"]["status"] = "suspended"
        return [self.event("risk_cutoff_observed", "The cutoff is latched for intrabar execution.", when=now)]

    def risk_clock(self, now, *, received=None):
        if "intrabar" not in self.state or not self.state["active"]:
            return []
        events = self.risk_cutoff(received if received is not None and received > now else now)
        previous = self.risk_clock_high
        if received is not None:
            previous = max(previous, received)
        if now < previous:
            events.append(self.event("risk_clock_rollback", "The processing clock moved backwards.",
                                     when=now, previous_at=previous.isoformat()))
            return events + self.finish("Clock unavailable", "Clock moved backwards during intrabar processing.")
        self.risk_clock_high = now
        return events

    def check(self, now, *, receipt=False):
        actions = self.risk_cutoff(now) if receipt and self.state["active"] else self.risk_clock(now)
        self.state["clock"] = now.isoformat()
        if not self.state["active"]:
            return actions
        if now < self.checked_at:
            return actions + self.finish("Clock unavailable", "Local IST clock moved backwards. Manual restart required.")
        self.checked_at = now
        if now.date().isoformat() != self.plan["session"] or now.date().isoformat() > self.plan["contract"]["expiry"]:
            return actions + self.finish("Session ended", "The configured date ended or the exact contract expired.")
        actions.extend(self.coverage_events(now))
        if now > self.cutoff + self.window or now >= self.end:
            return actions + self.finish("Cutoff passed", "The cutoff observation window ended. No exit price was fabricated.")
        actions.extend(self.history_deadline_events(now))
        if self.state["pending"] and now > dt.datetime.fromisoformat(self.state["pending"]["deadline"]):
            reason = ("The shadow observation window ended." if self.state["pending"].get("shadow") else
                      "No subsequent fresh observation arrived in the entry window.")
            actions.extend(paper.cancel_pending(self.state, reason))
        if (self.execution.minute is not None and self.execution.highest
                and now - self.execution.highest.traded_at > self.age):
            actions.extend(self.reset("Stale data", "The last accepted market trade exceeded the configured age. Warm-up reset."))
        return actions

    def history_deadline_events(self, now):
        if self.history is None or not (self.plan.get("diagnostics") or self.history_execution):
            return []
        due = candles.minute_of(now - self.history_window - dt.timedelta(microseconds=1)) - daily.MINUTE
        if (self.start <= due < self.cutoff and due + daily.MINUTE >= self.started_at
                and (self.history_missing is None or due > self.history_missing)):
            self.history_missing = due
            if not self.history.stable_trade(due):
                return [self.event("historical_missing", "No stabilized traded candle by its entry deadline.",
                                   when=now, candle=due.isoformat())]
        return []

    def eligible_for_signal(self):
        return not (self.state["position"] or self.state["trades"] or self.state["risk_trigger"] or self.state["pending"])

    def signal(self, minute, observed_at, tick):
        outcome, evidence = candles.evaluate(self.plan, self.cutoff, self.sampled.completed)
        if outcome == "unavailable":
            return [self.event("warmup", "The frozen strategy window is unavailable in consecutive observed bars.")]
        if outcome == "warming":
            return [self.event("warmup", "Waiting for enough completed observed bars before a signal can qualify.")]
        self.state["feed"] = "Current observations"
        if outcome == "no_signal":
            return [self.event("no_signal", "Completed observed bar did not qualify for an entry.")]
        evidence["observed_trigger_trade_at"] = tick.traded_at.isoformat()
        events = []
        if "intrabar" in self.state and self.decision_clock is not None:
            decided = self.decision_clock()
            events.extend(self.risk_clock(decided, received=observed_at))
            if not self.state["active"]:
                return events
            observed_at = decided
        return events + [self.arm_signal(evidence, minute, observed_at, minute + self.window,
                                         "Completed observed bar qualified.", clock_checked="intrabar" in self.state)]

    def arm_signal(self, evidence, minute, available_at, deadline, reason, *, shadow=False, clock_checked=False):
        if self.decision_clock is not None and not clock_checked:
            available_at = max(available_at, self.decision_clock())
        if available_at > deadline or available_at >= self.cutoff:
            return self.event("late_signal", "Signal became available after its entry deadline.", when=available_at,
                              candle=evidence["signal_candle"], available_at=available_at.isoformat())
        evidence["decided_at"] = available_at.isoformat()
        self.state["pending"] = {"signal": evidence, "deadline": deadline.isoformat(), "minute": minute.isoformat()}
        if shadow:
            self.state["pending"]["shadow"] = True
            return self.event("shadow_signal", reason, when=available_at, signal=evidence)
        return self.event("signal", reason + " Waiting for a subsequent fresh observation.", when=available_at, signal=evidence)

    def history_failure(self, now, reason):
        clock_events = self.risk_clock(now) if self.history_execution else []
        if not self.state["active"] or now < self.checked_at or now >= self.cutoff:
            return clock_events
        actions = clock_events + self.history_deadline_events(now)
        self.history.break_confirmation()
        if self.history_execution:
            actions.append(self.event("historical_snapshot_failed", "Historical read did not establish consistency.", when=now))
        if self.state["history"]["status"] != reason:
            self.state["history"]["status"] = reason
            actions.extend({**event, "at": now.isoformat()} for event in paper.cancel_pending(self.state, reason))
            actions.append(self.event("historical_status", reason, when=now))
        return actions

    def history_changes(self, changes, batch, now):
        actions, material = [], set()
        for change in changes:
            stamp = change.minute.isoformat()
            version = self.history.versions[change.minute]
            if change.kind in ("material_revision", "volume_revision"):
                is_material = change.kind == "material_revision"
                if is_material:
                    material.add(stamp)
                actions.append(self.event(
                    "historical_revision", "Dhan changed a previously observed historical minute.", when=now,
                    candle=stamp, material=is_material, first_visible_at=version.first_visible_at.isoformat(),
                    previous_prices=list(map(str, change.previous.prices)) if change.previous else None,
                    previous_volume=str(change.previous.raw_volume) if change.previous else None,
                    prices=list(map(str, change.current.prices)) if change.current else None,
                    volume=str(change.current.raw_volume) if change.current else None,
                ))
            elif self.plan.get("diagnostics") and change.minute + daily.MINUTE >= self.started_at:
                delay = now - (change.minute + daily.MINUTE)
                actions.append(self.event(
                    "historical_candle", "Historical candle " + change.kind.replace("_", " ") + ".", when=now,
                    candle=stamp, phase=change.kind, state=version.state, first_visible_at=version.first_visible_at.isoformat(),
                    delay_seconds=delay.total_seconds(),
                    missed_entry_window=delay > self.history_window, prices=list(map(str, change.current.prices)),
                ))
        if material:
            pending = self.state["pending"]
            if pending and any(row["minute"] in material for row in pending["signal"].get("strategy_candles", ())):
                reason = experiment.REVISION_CANCEL
                actions.extend({**event, "at": now.isoformat()} for event in paper.cancel_pending(self.state, reason))
            filled = self.state["position"] or (self.state["trades"][-1] if self.state["trades"] else None)
            if filled and (self.history_execution or not self.state["history"]["invalidated_fill"]):
                signal = filled["signal"]
                affected = [row["minute"] for row in signal.get("strategy_candles", ()) if row["minute"] in material]
                if affected:
                    self.state["history"]["invalidated_fill"] = True
                    if self.history_execution:
                        revised = self.state["history"]["revised_inputs"]
                        self.state["history"]["revised_inputs"] = sorted(set(revised) | set(affected))
                    actions.append(self.event(
                        "historical_fill_invalidated", "Historical inputs changed after the fill. The original fill is preserved.",
                        when=now, affected_candles=affected, original_entry=filled["entry"],
                        original_decision_at=signal["decided_at"],
                    ))
        if changes:
            stable = [stamp for stamp in self.history.versions if self.history.stable_trade(stamp)]
            latest = max(stable, default=None)
            self.state["history"].update(candles=len(stable), latest=latest.isoformat() if latest else None,
                                         latest_available_at=self.history.versions[latest].stabilized_at.isoformat()
                                         if latest else None)
            actions.append(self.event(
                "historical_batch", "Post-close Dhan history updated.", when=now, requested_at=batch.requested_at.isoformat(),
                date_only=batch.date_only, changes=len(changes), stabilized_traded_minutes=len(stable),
            ))
        return actions

    def history_response(self, batch, now):
        clock_events = self.risk_clock(now, received=batch.requested_at) if self.history_execution else []
        if not self.state["active"] or now < self.checked_at or now >= self.cutoff:
            return clock_events
        actions = clock_events + self.history_deadline_events(now)
        response_id = self.history_response_id + 1 if self.history_execution else None
        changes = self.history.ingest(batch, now, self.start, self.cutoff, response_id=response_id)
        if changes is None:
            return actions
        if self.history_execution:
            self.history_response_id = response_id
            actions.append(self.event("historical_snapshot", "Validated post-close response delta.", when=now,
                                      response_id=response_id, contract=self.plan["contract"],
                                      **experiment.snapshot(batch, changes)))
        actions.extend(self.history_changes(changes, batch, now))
        status = self.state["history"]
        if status["invalidated_fill"]:
            message = "Historical fill inputs revised. New entries are blocked."
        elif status["candles"]:
            lane = "experimental signals" if self.history_execution else "shadow evaluation"
            message = "Stabilized traded candles available for " + lane
        else:
            message = "Waiting for stabilized historical candles"
        if status["status"] != message:
            status["status"] = message
            actions.append(self.event("historical_status", message, when=now))
        next_minute = candles.minute_of(now)
        target = next_minute - daily.MINUTE
        deadline = next_minute + self.history_window
        if (status["invalidated_fill"] or not self.state["connected"] or not self.eligible_for_signal()
                or next_minute < self.started_at or next_minute >= self.cutoff
                or (now > deadline and not self.history_execution)):
            return actions
        bars = self.history.ending_at(target)
        if not bars:
            return actions
        outcome, evidence = candles.evaluate(self.plan, self.cutoff, bars)
        if self.history_execution:
            return actions + self.historical_signal(outcome, evidence, bars, next_minute, now, deadline)
        if outcome in ("unavailable", "warming") or not self.history.first_evaluation(target, bars):
            return actions
        if outcome == "no_signal":
            return actions + [self.event("no_signal", "Stabilized historical bar did not qualify for a shadow signal.", when=now,
                                         candle=target.isoformat())]
        evidence["candle_source"] = candles.HISTORICAL
        evidence["candle_available_at"] = self.history.versions[target].stabilized_at.isoformat()
        evidence["strategy_candles"] = [
            {"minute": stamp.isoformat(), "available_at": self.history.versions[stamp].stabilized_at.isoformat(),
             "prices": list(map(str, prices))} for stamp, prices in bars
        ]
        return actions + [self.arm_signal(evidence, next_minute, now, deadline,
                                          "Stabilized historical bar qualified for a shadow signal.", shadow=True)]

    def historical_signal(self, outcome, evidence, bars, minute, available, deadline):
        if outcome != "signal":
            return []
        decided = self.decision_clock() if self.decision_clock is not None else available
        events = self.risk_clock(decided, received=available)
        if not self.state["active"]:
            return events
        reference = self.history_reference
        ready_after = self.state["intrabar"]["ready_after"]
        rows = experiment.dependencies(self.history, bars)
        if decided > deadline or not experiment.current_reference(reference, ready_after, decided, self.age, self.cutoff):
            reason = ("Historical signal missed its original deadline." if decided > deadline else
                      "Historical signal lacked a fresh trade from the current WebSocket connection.")
            rejected = (minute, reason)
            if self.history_rejection != rejected:
                self.history_rejection = rejected
                events.append(self.event("historical_signal_rejected", reason, when=decided,
                                         candle=evidence["signal_candle"], deadline=deadline.isoformat()))
            return events
        if not self.history.first_evaluation(bars[-1][0], experiment.signal_version(rows)):
            return events
        self.state["history"]["signal_commit"] = None
        evidence.update(candle_source=experiment.SOURCE, candle_available_at=experiment.signal_availability(rows),
                        strategy_candles=rows, historical_response_at=available.isoformat(), reference=reference,
                        entry_deadline=deadline.isoformat(), historical_response_id=self.history_response_id)
        return events + [self.arm_signal(evidence, minute, decided, deadline, "Experimental historical signal qualified.",
                                         clock_checked=True)]

    def historical_entry_rejection(self, pending, sample, rejection, reason, *, when=None):
        return self.event("historical_entry_rejected", reason, when=when, rejection=rejection,
                          observation=sample, observation_id=sample["observation_id"], deadline=pending["deadline"],
                          signal_response_id=pending["signal"]["historical_response_id"])

    def historical_fill_timing(self, pending, sample):
        evaluated = dt.datetime.fromisoformat(sample["evaluated_at"])
        filled = self.decision_clock() if self.decision_clock is not None else evaluated
        events = self.risk_clock(filled, received=evaluated)
        if not self.state["active"]:
            return events, None
        deadline = dt.datetime.fromisoformat(pending["deadline"])
        if (filled > deadline or self.risk_cutoff_seen is not None
                or filled - dt.datetime.fromisoformat(sample["trade_at"]) > self.age):
            reason = "Historical entry missed its deadline, cutoff or trade freshness gate."
            events.append(self.historical_entry_rejection(pending, sample, "late_or_stale", reason, when=filled))
            return events + paper.cancel_pending(self.state, reason), None
        commit = self.state["history"]["signal_commit"]
        return events, {"signal_commit_observed_at": commit["observed_at"], "fill_decided_at": filled.isoformat(),
                        "signal_response_id": commit["response_id"], "observation_id": sample["observation_id"]}

    def fill(self, minute, tick, received, *, exit_fill=False, sample=None):
        state, plan = self.state, self.plan
        price = tick.price
        observation = {"trade_at": tick.traded_at.isoformat(), "observed_at": received.isoformat(), "observed_price": str(price),
                       "basis": plan["policy"]["version"]}
        if exit_fill:
            entry = state["position"]
            try:
                if sample is None:
                    costs = daily.trade_costs(Decimal(entry["entry"]["observed_price"]), price, plan["settings"])
                    trade = {**entry, "exit": observation, **costs}
                elif "intrabar_risk" in plan and sample["normalized_price"] is None:
                    return [self.event("risk_rejected", "The cutoff trade has no unambiguous grid price.",
                                       exit_reason="cutoff", rejection="off_grid", observation=sample)
                            ] + self.finish("Cutoff unresolved", "The cutoff trade has no unambiguous grid price.")
                else:
                    trade = risk.exit_trade(plan, entry, sample, "cutoff")
            except daily.BacktestError:
                rejected = [] if sample is None else [self.event(
                    "risk_rejected", "Slippage made the observed cutoff exit invalid.",
                    exit_reason="cutoff", rejection="unmodelable_price", observation=sample)]
                return rejected + self.finish("Cutoff unresolved", "Modeled slippage made the observed cutoff exit invalid.")
            state["trades"].append(trade)
            state["position"] = None
            if sample is not None:
                state["intrabar"]["status"] = "closed"
            events = [self.event("exit", "Modeled exit based on the timely observed cutoff trade.", trade=trade)]
            events.extend(paper.hit_limit(state, {"plan": plan}, trade["net_per_unit"], "realized"))
            return events + self.finish("Completed", "Configured cutoff finished the paper run.")
        if self.history is not None and not self.history_execution:
            return []
        pending = state["pending"]
        if pending is None or pending["minute"] != minute.isoformat() or received >= self.cutoff:
            return []
        decided = dt.datetime.fromisoformat(pending["signal"]["decided_at"])
        deadline = dt.datetime.fromisoformat(pending["deadline"])
        events, timing = [], {}
        if self.history_execution:
            commit = state["history"]["signal_commit"]
            if (commit is None or commit["response_id"] != pending["signal"]["historical_response_id"]
                    or not decided <= dt.datetime.fromisoformat(commit["observed_at"]) < tick.traded_at <= received
                    or sample["generation"] != pending["signal"]["reference"]["generation"]):
                return [self.historical_entry_rejection(pending, sample, "before_commit",
                                                        "Trade did not follow the committed historical decision.")]
        if (received <= decided or tick.traded_at <= decided
                or received > deadline):
            return events
        if sample is not None:
            intrabar = state["intrabar"]
            if self.risk_cutoff_seen is not None or not risk.current_trade(sample, intrabar["ready_after"], self.age, self.cutoff):
                return events
        fee, slip = (Decimal(plan["settings"][k]) for k in ("round_trip_fee", "slippage_per_fill"))
        entry_costs = -(fee + 2 * slip)
        if self.history_execution and entry_costs <= -Decimal(plan["risk"]["loss_limit"]):
            events, timing = self.historical_fill_timing(pending, sample)
            if timing is None:
                return events
        blocked = paper.hit_limit(state, {"plan": plan}, entry_costs, "entry_costs")
        if blocked:
            return events + blocked
        levels = None
        if sample is not None and "intrabar_risk" in plan:
            normalized = sample["normalized_price"]
            try:
                if normalized is None:
                    raise daily.BacktestError("The entry observation has no unambiguous grid price.")
                levels = risk.position_levels(plan["intrabar_risk"], normalized,
                                              sample["evaluated_at"], sample["generation"])
            except daily.BacktestError as exc:
                return events + paper.cancel_pending(state, str(exc))
            price, observation = Decimal(normalized), sample
        elif self.history_execution:
            observation = sample
        modeled = str(daily.modeled_buy(price, slip))
        if self.history_execution:
            events, timing = self.historical_fill_timing(pending, sample)
            if timing is None:
                return events
            if levels is not None:
                levels["activated_at"] = timing["fill_decided_at"]
        position = {"signal": pending["signal"], "entry": observation, "modeled_entry": modeled}
        if levels is not None:
            position["intrabar"] = levels
        if sample is not None:
            state["intrabar"]["status"] = "monitoring"
        state.update(position=position, pending=None)
        when = dt.datetime.fromisoformat(timing["fill_decided_at"]) if timing else None
        return events + [self.event("entry", "Modeled buy from a subsequent fresh trade observation.", when=when,
                                    position=position, **timing)]

    def risk_sample(self, tick, received):
        if "intrabar" not in self.state:
            return None
        evaluated = self.decision_clock() if self.decision_clock is not None else received
        grid = (dict(normalized_price=risk.grid_price(tick.price, self.plan), basis=risk.VERSION)
                if "intrabar_risk" in self.plan else dict(basis=experiment.RAW_BASIS))
        if self.history_execution:
            self.observation_id += 1
            grid["observation_id"] = self.observation_id
        return {"trade_at": tick.traded_at.isoformat(), "observed_at": received.isoformat(),
                "evaluated_at": evaluated.isoformat(), "clock_floor_at": max(self.risk_clock_high, received).isoformat(),
                "observed_price": str(tick.price), **grid,
                "security_id": tick.security_id, "segment": tick.segment,
                "generation": self.state["intrabar"]["generation"]}

    def consider_risk(self, sample):
        if (sample is None or self.state["position"] is None or self.risk_exit is not None
                or self.risk_cutoff_seen is not None):
            return []
        intrabar = self.state["intrabar"]
        if sample.get("normalized_price", sample["observed_price"]) is not None and risk.current_trade(
                sample, intrabar["ready_after"], self.age, self.cutoff):
            intrabar["status"] = "monitoring"
        if "intrabar_risk" not in self.plan:
            return []
        reason = risk.exit_candidate(self.state["position"], sample, intrabar["ready_after"], self.age, self.cutoff)
        if reason is None:
            return []
        try:
            trade = risk.exit_trade(self.plan, self.state["position"], sample, reason)
        except daily.BacktestError:
            return [self.event("risk_rejected", "Slippage made the sampled risk exit invalid.",
                               exit_reason=reason, rejection="unmodelable_price", observation=sample)]
        self.risk_exit = trade
        return []

    def staged_risk_exit(self, trade, admitted):
        state = deepcopy(self.state)
        state.update(active=False, connected=False, position=None, feed="Completed", clock=admitted.isoformat())
        state["intrabar"].update(status="closed", ready_after=None)
        state["trades"].append(trade)
        events = [self.event("exit", "Modeled intrabar exit from the sampled threshold crossing.", when=admitted,
                             trade=trade, decision_at=trade["exit"]["evaluated_at"], admitted_at=admitted.isoformat())]
        events.extend(paper.hit_limit(state, {"plan": self.plan}, trade["net_per_unit"], "realized"))
        return state, events

    def observe(self, tick, received):
        actions = self.check(received, receipt=True)
        if not self.state["active"]:
            return actions
        if tick.segment != wire.MCX or tick.security_id != self.plan["contract"]["security_id"]:
            return actions + self.finish("Unavailable", "Wrong contract or exchange segment on the market feed.")
        traded_at = tick.traded_at
        minute = candles.minute_of(traded_at)
        freshness = self.execution.freshness(traded_at, received)
        outcome = self.execution.classify(tick, freshness)
        if self.coverage and received >= self.start:
            self.coverage.record(outcome, tick, freshness=freshness)
        if outcome != "accepted" and "intrabar" in self.state and self.state["position"] is not None:
            actions.append(self.event("risk_input_rejected", "This trade could not supply an intrabar exit.",
                                      trade_at=traded_at.isoformat(), observed_at=received.isoformat(),
                                      observed_price=str(tick.price), freshness=freshness, outcome=outcome,
                                      generation=self.state["intrabar"]["generation"]))
        if outcome == "timestamp_rejected" and self.state["feed"] != "Timestamp rejected":
            return actions + self.reset("Timestamp rejected", "Out-of-order or ambiguous same-second trade. Warm-up reset.")
        if outcome in ("stale", "future", "cross_minute") and self.state["feed"] != "Stale data":
            return actions + self.reset("Stale data", "Late or future market trade rejected. Warm-up reset.")
        if outcome != "accepted":
            return actions

        self.execution.accept(tick)
        self.state["last_trade"] = {"trade_at": traded_at.isoformat(), "observed_at": received.isoformat(), "price": str(tick.price)}
        timely = received <= minute + self.window
        previous = self.execution.minute
        contiguous = previous is not None and minute - previous == daily.MINUTE and timely
        exit_continuous = contiguous and self.execution.continuous
        if previous != minute and not contiguous and previous is not None:
            actions.extend(self.reset("Gap", experiment.CONTINUITY_GAP,
                                      preserve_historical_pending=self.history_execution))
        sample = self.risk_sample(tick, received)
        if sample is not None:
            clock_events = self.risk_clock(dt.datetime.fromisoformat(sample["evaluated_at"]), received=received)
            # A cutoff marker precedes the sample. A clock failure's terminal
            # events follow it so the rejected sample still has provenance.
            actions.extend(event for event in clock_events if event["kind"] == "risk_cutoff_observed")
            actions.append(self.event("risk_observation", "An exact-contract trade passed freshness and ordering checks.",
                                      observation=sample))
            actions.extend(event for event in clock_events if event["kind"] != "risk_cutoff_observed")
            if not self.state["active"]:
                return actions
            if self.history_execution:
                self.history_reference = sample
        if previous == minute:
            if self.history is None:
                self.sampled.add(tick, received)
            actions.extend(self.consider_risk(sample))
            return actions + (self.fill(minute, tick, received, sample=sample) if timely else [])
        if minute >= self.cutoff:
            if self.state["position"] and exit_continuous and minute == self.cutoff:
                return actions + self.fill(minute, tick, received, exit_fill=True, sample=sample)
            return actions + self.finish("Cutoff reached", "No defensible cutoff observation for an exit. New entries are blocked.")
        self.execution.minute, self.execution.continuous = minute, contiguous
        actions.extend(self.consider_risk(sample))
        if self.history is not None:
            self.state["feed"] = "Current observations" if contiguous else "Warming up"
            if not contiguous:
                actions.append(self.event("warmup", "Trade continuity restarted. Waiting for a subsequent timely observation."))
            return actions + (self.fill(minute, tick, received, sample=sample) if self.history_execution and timely else [])
        completed = self.sampled.opening(minute, tick, received, discard=not contiguous)
        if not contiguous:
            self.state["feed"] = "Warming up"
            return actions + [self.event("warmup", "First minute discarded after start or a continuity reset.")]
        if completed is None:
            return actions
        stamp, _, prices, observations = completed
        actions.append(self.event("bar_completed", "Observed IST minute completed.", candle=stamp.isoformat(),
                                  prices=[str(p) for p in prices], observations=observations))
        if self.eligible_for_signal():
            actions.extend(self.signal(minute, received, tick))
        return actions


def append(db, key, plan_hash, state, events):
    past = db.execute("select seq,digest from research_live_paper_audit where run_id=? order by seq desc limit 1", (key,)).fetchone()
    seq, previous = past or (0, plan_hash)
    record = daily.encode({"state": state, "events": events})
    db.execute("insert into research_live_paper_audit(run_id,seq,record,digest) values (?,?,?,?)",
               (key, seq + 1, record, daily.fingerprint(previous, record)))
    db.execute("update research_live_paper_runs set active=?,checkpoint=? where id=?", (int(state["active"]), daily.encode(state), key))
    return seq + 1


class Dashboard:
    def __init__(self, store, feed=None, clock=None, *, auth=None, history_pacer=None, experimental=False):
        if experimental and not isinstance(getattr(store, "acceptance", None), AcceptanceDatabase):
            raise IsolationError("Experimental execution requires an authorized acceptance store.")
        self.store = store
        self.auth = auth if auth is not None else dhan_auth.DhanAuth.from_env()
        self.feed = feed if feed is not None else wire.Feed()
        self.quote_feed = wire.QuotePoll()
        self.history_pacer = history_pacer if history_pacer is not None else dhan_chart.FetchPacer()
        self.transport_mode = "injected-test" if feed is not None else "provider"
        self.clock = clock if clock is not None else Clock()
        self.experimental = experimental
        self.owner = uuid.uuid4().hex
        self.lock = threading.Lock()
        self.worker = None
        self.engine = None
        self.key = None
        self.stopped = None
        self.reconnect = None
        self.digest = None
        self.checkpoint = None
        # Interrupted runs terminate on application startup. An older process cannot write to them again.
        with closing(store.db()) as db, db:
            db.execute("begin immediate")
            for key, digest, raw in db.execute("select id,plan_hash,checkpoint from research_live_paper_runs where active=1").fetchall():
                checkpoint = json.loads(raw)
                checkpoint.update(active=False, connected=False, feed="Interrupted", clock=self.clock.now().isoformat())
                reason = "Application restarted. Pending actions canceled. A new run requires a manual start."
                risk.unresolved(checkpoint, reason)
                if "intrabar" in checkpoint:
                    checkpoint["intrabar"]["ready_after"] = None
                append(db, key, digest, checkpoint, paper.cancel_pending(checkpoint, reason) +
                       [paper.decision("interrupted", checkpoint["clock"], reason)])

    def start(self, request):
        if self.experimental and request.get("candle_source") == experiment.SOURCE:
            with closing(self.store.db()):
                pass
        now = self.clock.now()
        contract, plan = settings(request, now, experimental=self.experimental)
        plan["transport_mode"] = self.transport_mode
        if not self.auth.configured:
            raise daily.BacktestError("Configure Dhan authentication on the backend.", 503)
        if plan.get("transport") != wire.REST_QUOTE and not self.feed.available():
            raise daily.BacktestError("Dhan live feed unavailable. Install the supported websockets dependency.", 503)
        with self.lock:
            if self.worker is not None and self.worker.is_alive():
                raise daily.BacktestError("Stop the current paper feed and wait for it to disconnect.", 409)
            if "intrabar_risk" in plan or plan.get("history_mode") == experiment.MODE:
                now = self.clock.now()
                if now.date().isoformat() != plan["session"] or now >= boundary(plan, plan["settings"]["cutoff"]):
                    raise daily.BacktestError("Contract verification completed after the paper start window.")
            engine = Observations(plan, now, decision_clock=self.clock.now)
            definition, state = daily.encode(plan), daily.encode(engine.state)
            digest = daily.fingerprint(MODE, definition)
            with closing(self.store.db()) as db, db:
                try:
                    key = db.execute("insert into research_live_paper_runs(owner,active,plan,plan_hash,checkpoint) values (?,1,?,?,?)",
                                     (self.owner, definition, digest, state)).lastrowid
                except sqlite3.IntegrityError:
                    raise daily.BacktestError("Another local session is already active.", 409) from None
                append(db, key, digest, engine.state, [engine.event("start", "Manual paper start. Waiting for exact contract and current observations.")])
            self.key, self.engine, self.digest = key, engine, digest
            self.checkpoint = state
            self.stopped = threading.Event()
            self.reconnect = threading.Event()
            self.worker = threading.Thread(target=self.run, args=(contract,), daemon=True)
            self.worker.start()
            return {"id": key}

    def save(self, actions):
        if not actions:
            return
        signal_record = None
        try:
            with closing(self.store.db()) as db, db:
                db.execute("begin immediate")
                owner = db.execute("select owner,active from research_live_paper_runs where id=?", (self.key,)).fetchone()
                if owner != (self.owner, 1):
                    self.engine.state.update(active=False, connected=False, feed="Interrupted", pending=None)
                    risk.unresolved(self.engine.state, "The run no longer owns the saved checkpoint.")
                    self.stopped.set()
                    return
                proposal = self.engine.risk_exit
                self.engine.risk_exit = None
                if proposal is not None:
                    self.save_risk_exit(db, actions, proposal)
                else:
                    signal_record = append(db, self.key, self.digest, self.engine.state, actions)
        except sqlite3.Error:
            # Discard speculative changes to signal, position or ledger if their journal did not commit.
            self.engine.state = json.loads(self.checkpoint)
            self.engine.state.update(active=False, connected=False, feed="Storage unavailable", pending=None)
            risk.unresolved(self.engine.state, "Storage unavailable. The last committed position is retained.")
            if self.engine.risk_cutoff_seen is not None:
                self.engine.state["intrabar"]["cutoff_observed_at"] = self.engine.risk_cutoff_seen.isoformat()
            self.stopped.set()
            raise
        self.checkpoint = daily.encode(self.engine.state)
        if self.engine.history_execution and signal_record is not None and any(event["kind"] == "signal" for event in actions):
            observed = self.clock.now()
            events = self.engine.risk_clock(observed)
            if self.engine.state["active"]:
                signal = self.engine.state["pending"]["signal"]
                proof = {"response_id": signal["historical_response_id"], "signal_record": signal_record,
                         "observed_at": observed.isoformat()}
                self.engine.state["history"]["signal_commit"] = proof
                events.append(self.engine.event("historical_signal_commit", "SQLite returned from the signal commit.",
                                                when=observed, **proof))
            self.save(events)
        if not self.engine.state["active"]:
            self.stopped.set()

    def save_risk_exit(self, db, actions, trade):
        engine = self.engine
        observed = trade["exit"]
        if not engine.state["active"]:
            event = engine.event("risk_rejected", "The run ended before the sampled crossing could commit.",
                                 exit_reason=trade["exit_reason"], rejection="terminal_before_commit", observation=observed)
            append(db, self.key, self.digest, engine.state, actions + [event])
            return
        attempted = self.clock.now()
        events = engine.risk_clock(attempted)
        checked = attempted
        if engine.state["active"] and engine.risk_cutoff_seen is None:
            staged, exit_events = engine.staged_risk_exit(trade, attempted)
            db.execute("savepoint intrabar_exit")
            append(db, self.key, self.digest, staged, actions + exit_events)
            db.execute("pragma busy_timeout=0")
            seq, previous = db.execute(
                "select a.seq, coalesce(p.digest, ?) from research_live_paper_audit a "
                "left join research_live_paper_audit p on p.run_id=a.run_id and p.seq=a.seq-1 "
                "where a.run_id=? order by a.seq desc limit 1", (self.digest, self.key)
            ).fetchone()
            # This clock read authorizes the transaction after its preparatory
            # writes. The final admission record and the exit commit together.
            checked = self.clock.now()
            events.extend(engine.risk_clock(checked))
            if engine.state["active"] and engine.risk_cutoff_seen is None:
                staged, exit_events = engine.staged_risk_exit(trade, checked)
                record = daily.encode({"state": staged, "events": actions + exit_events})
                db.execute("update research_live_paper_audit set record=?,digest=? where run_id=? and seq=?",
                           (record, daily.fingerprint(previous, record), self.key, seq))
                db.execute("update research_live_paper_runs set checkpoint=? where id=?",
                           (daily.encode(staged), self.key))
                commit_start = self.clock.monotonic()
                db.commit()
                engine.state = staged
                self.stopped.set()
                self.record_commit_completion(db, checked, commit_start)
                return
            db.execute("rollback to intrabar_exit")
            db.execute("release intrabar_exit")
        rejection = "clock_unavailable" if not engine.state["active"] else "cutoff_before_commit"
        events.append(engine.event("risk_rejected", "The sampled crossing missed exit commit admission.",
                                   exit_reason=trade["exit_reason"], rejection=rejection,
                                   observation=observed, admission_attempted_at=attempted.isoformat(),
                                   admission_checked_at=checked.isoformat()))
        if engine.state["active"]:
            events.extend(engine.check(checked))
        append(db, self.key, self.digest, engine.state, actions + events)

    def record_commit_completion(self, db, admitted, started):
        elapsed = max(0, round((self.clock.monotonic() - started) * 1_000_000_000))
        returned = self.clock.now()
        event = self.engine.event("risk_commit_completion", "SQLite commit returned successfully.",
                                  when=returned, admitted_at=admitted.isoformat(), commit_call_elapsed_ns=elapsed)
        # The fill is already durable. A separate diagnostic write may fail
        # without changing its outcome or claiming when SQLite wrote it.
        try:
            with db:
                db.execute("begin immediate")
                append(db, self.key, self.digest, self.engine.state, [event])
        except sqlite3.Error:
            pass

    def transition(self, action, *, received=None):
        with self.lock:
            if not self.stopped.is_set():
                now = self.clock.now()
                events = self.engine.risk_clock(now, received=received)
                if self.engine.state["active"]:
                    events.extend(action(self.engine, now))
                self.save(events)

    @staticmethod
    def change(engine, now, feed, reason, *, terminal=False):
        if engine.state["active"]:
            actions = engine.check(now)
            if engine.state["active"]:
                engine.state["connected"] = False
                actions.extend(engine.finish(feed, reason) if terminal else engine.reset(feed, reason))
            return actions
        return []

    def record_failure(self, failure, attempt, delay):
        def record(engine, now):
            rest = failure.stage == "quote_poll"
            if delay is not None:
                action = "Retrying quote poll" if rest else "Reconnecting"
                actions = self.change(engine, now, action, f"{failure} {action} in {delay:g} seconds.")
            else:
                exhausted = ("Dhan quote feed unavailable after bounded retry attempts." if rest else
                             "Dhan feed unavailable after bounded reconnect attempts.")
                reason = exhausted if failure.retry else str(failure)
                actions = self.change(engine, now, "Unavailable", reason, terminal=True)
            if failure.stage is not None:
                actions.insert(0, paper.decision("transport_failure", now.isoformat(), str(failure),
                                                 attempt=attempt + 1, **failure.diagnostics()))
            return actions

        self.transition(record)

    def run_quote(self, contract):
        self.transition(lambda e, now: e.check(now) + [e.event("contract_pinned",
                        "REST quote pinned to the previously verified exact MCX option.", segment=wire.SEGMENT,
                        security_id=contract.security_id, interval_seconds=wire.QUOTE_INTERVAL)])
        failures, retry_at = 0, 0.0
        rejected, auth_retried = None, False
        risk_credentials = None
        while not self.stopped.is_set():
            self.transition(lambda e, now: e.check(now))
            if self.stopped.is_set():
                return
            remaining = max(retry_at, self.quote_feed.ready_at) - self.clock.monotonic()
            if remaining > 0:
                self.clock.wait(self.stopped, min(remaining, .25))
                continue
            credentials = self.auth.get(rejected=rejected, stopped=self.stopped)
            rejected = None
            if self.stopped.is_set():
                return
            requested = None
            if "intrabar_risk" in self.engine.plan:
                if risk_credentials is not None and risk_credentials != credentials:
                    self.transition(lambda e, now: self.change(
                        e, now, "Reconnecting", "Dhan access token rotated. Waiting for fresh observations."))
                risk_credentials = credentials
                def mark_request(engine, now):
                    nonlocal requested
                    requested = now
                    return []

                self.transition(mark_request)
                if self.stopped.is_set():
                    return
            try:
                tick, spread = self.quote_feed.poll(contract, credentials.client_id, credentials.token, self.clock.monotonic)
            except wire.FeedError as failure:
                delay = None
                if failure.auth_rejected:
                    if not auth_retried:
                        rejected, auth_retried = credentials, True
                        self.record_failure(failure, failures, wire.QUOTE_INTERVAL)
                        continue
                    self.auth.reject(credentials, stopped=self.stopped)
                elif failure.retry and failures < len(BACKOFF):
                    provider_delay = failure.retry_after or 0
                    if provider_delay <= BACKOFF[-1]:
                        delay = max(BACKOFF[failures], provider_delay)
                    else:
                        failure.retry = False
                self.record_failure(failure, failures, delay)
                if delay is None:
                    return
                failures += 1
                retry_at = self.clock.monotonic() + delay
            else:
                self.auth.verified(credentials)
                received = self.clock.now()
                if requested is None:
                    self.transition(lambda e, now: e.quote(tick, spread, received))
                else:
                    self.transition(lambda e, now: e.quote(tick, spread, received, requested_at=requested),
                                    received=received)
                failures = 0
                auth_retried = False

    def run_history(self, contract, engine, stopped):
        session = dt.date.fromisoformat(engine.plan["session"])
        date_only = False
        fallback_after = 0.0
        def historical_clock():
            with self.lock:
                if self.engine is not engine or stopped.is_set():
                    raise InterruptedError
                now = self.clock.now()
                self.save(engine.risk_clock(now))
                if stopped.is_set() or engine.risk_cutoff_seen is not None:
                    raise InterruptedError
                return now

        poll_clock = historical_clock if engine.history_execution else self.clock.now
        while not stopped.is_set():
            try:
                now = poll_clock()
            except (InterruptedError, sqlite3.Error):
                return
            if now >= engine.cutoff:
                return
            if (now if engine.history_execution else self.clock.now()) < engine.start:
                stopped.wait(candles.HISTORY_POLL_SECONDS)
                continue
            trace = {}
            terminal = False
            try:
                batch = dhan_chart.read_intraday(
                    contract, session, self.auth, self.history_pacer, trace=trace, clock=poll_clock,
                    date_only=date_only, allow_fallback=self.clock.monotonic() >= fallback_after, require_order=True,
                    stopped=stopped,
                )
            except (InterruptedError, sqlite3.Error):
                return
            except dhan_chart.ChartError as exc:
                batch = None
                terminal = exc.stop_batch and exc.status != 429
                failure = "Historical candles paused for the Dhan request limit." if exc.status == 429 else str(exc)
            except Exception:
                batch, failure = None, "The historical candle request failed safely."
            if trace.get("date_only"):
                fallback_after = self.clock.monotonic() + 60
            with self.lock:
                if self.engine is not engine or stopped.is_set():
                    return
                try:
                    if batch is None:
                        self.save(engine.history_failure(self.clock.now(), failure))
                    else:
                        if batch.date_only and batch.candles:
                            date_only = True
                        self.save(engine.history_response(batch, self.clock.now()))
                except sqlite3.Error:
                    return
                if terminal:
                    return
            stopped.wait(candles.HISTORY_POLL_SECONDS)

    def run(self, contract):
        try:
            rest = self.engine.plan.get("transport") == wire.REST_QUOTE
            risk_enabled = "intrabar_risk" in self.engine.plan
            if not rest or self.engine.history is not None or risk_enabled:
                if not risk_enabled:
                    self.feed.resolve(contract, dt.date.fromisoformat(self.engine.plan["session"]))
                self.transition(lambda e, now: e.check(now) + [e.event("contract_resolved", "Exact active option matched the official instrument master.")])
            if self.engine.history is not None and not self.stopped.is_set():
                threading.Thread(target=self.run_history, args=(contract, self.engine, self.stopped), daemon=True).start()
            if rest:
                return self.run_quote(contract)
            attempt = 0
            rejected, auth_retried = None, False
            while not self.stopped.is_set():
                self.transition(lambda e, now: e.check(now))
                if self.stopped.is_set():
                    return
                credentials = self.auth.get(rejected=rejected, stopped=self.stopped)
                rejected = None
                if self.stopped.is_set():
                    return
                try:
                    with self.feed.connect(contract, credentials.client_id, credentials.token) as stream:
                        self.transition(lambda e, now: e.connected(now))
                        next_refresh_check = self.clock.monotonic()
                        while not self.stopped.is_set():
                            if self.reconnect.is_set():
                                self.reconnect.clear()
                                raise wire.FeedError("Controlled disconnect completed.", retry=True)
                            if self.clock.monotonic() >= next_refresh_check and self.auth.refresh_due(credentials):
                                next_refresh_check = self.clock.monotonic() + 1
                                if self.auth.get(stopped=self.stopped) != credentials:
                                    break
                            try:
                                raw = stream.recv(timeout=.25)
                            except TimeoutError:
                                self.transition(lambda e, now: e.check(now) + e.sample_pong(getattr(stream, "latency", None), now))
                                continue
                            received = self.clock.now()
                            if self.reconnect.is_set():
                                failure = wire.provider_disconnect(raw)
                                if failure is not None:
                                    raise failure
                                continue
                            packets = wire.decode_message(raw, contract)
                            if any(tick is not None for _, tick in packets):
                                self.auth.verified(credentials)
                                auth_retried = False
                            self.transition(lambda e, now: [] if self.reconnect.is_set() else
                                            e.receive_packets(packets, received, getattr(stream, "latency", None)),
                                            received=received)
                except wire.FeedError as failure:
                    if failure.auth_rejected:
                        if not auth_retried:
                            rejected, auth_retried = credentials, True
                            self.record_failure(failure, attempt, 0)
                            continue
                        self.auth.reject(credentials, stopped=self.stopped)
                    delay = BACKOFF[attempt] if failure.retry and attempt < len(BACKOFF) else None
                    self.record_failure(failure, attempt, delay)
                    if delay is None or self.clock.wait(self.stopped, delay):
                        return
                    attempt += 1
                else:
                    self.transition(lambda e, now: self.change(e, now, "Reconnecting",
                                    "Dhan access token rotated. Waiting for fresh observations."))
        except dhan_auth.AuthCancelled:
            return
        except dhan_auth.AuthError as exc:
            self.transition(lambda e, now: self.change(e, now, "Unavailable", str(exc), terminal=True))
        except wire.FeedError as exc:
            self.transition(lambda e, now: self.change(e, now, "Unavailable", str(exc), terminal=True))
        except Exception:
            # Transport errors may contain a credential-bearing request URL. Never emit the exception.
            try:
                self.transition(lambda e, now: self.change(e, now, "Unavailable", "The market-data worker failed safely.", terminal=True))
            except sqlite3.Error:
                with self.lock:
                    self.engine.state.update(active=False, connected=False, feed="Storage unavailable", pending=None)
                    self.stopped.set()

    def stop(self, key):
        worker = None
        with self.lock:
            if key == self.key and self.engine.state["active"]:
                e = self.engine
                self.stopped.set()
                e.state["clock"] = self.clock.now().isoformat()
                events = e.risk_clock(dt.datetime.fromisoformat(e.state["clock"]))
                if e.state["active"]:
                    events.extend(e.finish("Stopped", risk.MANUAL_STOP_REASON))
                self.save(events)
                worker = self.worker
        if worker is not None:
            worker.join(timeout=1.5)
        return self.view(key)

    def request_reconnect(self, key):
        with self.lock:
            if key != self.key or not self.engine.state["connected"] or self.stopped.is_set():
                raise daily.BacktestError("A connected paper feed is required for the controlled reconnect.", 409)
            if self.engine.plan.get("transport") == wire.REST_QUOTE:
                raise daily.BacktestError("Controlled reconnect applies to the WebSocket feed.", 409)
            self.reconnect.set()
            self.save(self.change(self.engine, self.clock.now(), "Disconnecting",
                                  "Controlled disconnect requested. Pending entries canceled and warm-up reset."))
        return self.view(key, verify=False)

    def show_state(self):
        with self.lock, closing(self.store.db()) as db:
            rows = db.execute("select id,plan,checkpoint from research_live_paper_runs order by id desc limit 100").fetchall()
            active = self.key if self.engine and self.engine.state["active"] else None
        return {"active": active, "mode": MODE, "dependency_available": self.feed.available(),
                **({"experimental_historical_paper": True} if self.experimental else {}),
                "provider": "Entitlement unverified until Dhan supplies current observations.",
                "runs": [{"id": key, "contract": json.loads(p)["contract"], "session": json.loads(p)["session"],
                          "feed": json.loads(s)["feed"]} for key, p, s in rows]}

    def view(self, key, *, verify=True, export=False):
        with self.lock, closing(self.store.db()) as db, db:
            db.execute("begin")
            row = db.execute("select plan,plan_hash,checkpoint from research_live_paper_runs where id=?", (key,)).fetchone()
            if row is None:
                raise daily.BacktestError("This live-data paper run is not saved.", 404)
            definition, digest, checkpoint = row
            plan, state = json.loads(definition), json.loads(checkpoint)
            records = (db.execute("select seq,record,digest from research_live_paper_audit where run_id=? order by seq", (key,)).fetchall()
                       if verify else list(reversed(db.execute("select seq,record,digest from research_live_paper_audit "
                                                              "where run_id=? order by seq desc limit 16", (key,)).fetchall())))
            if verify:
                verify_audit(definition, digest, checkpoint, records)
            current = deepcopy(self.engine.state) if not verify and key == self.key and state["active"] else state
            if export and state["active"]:
                raise daily.BacktestError("Stop the paper feed or wait for cutoff before exporting its audit.", 409)
            events = [event for _, record, _ in (records if export else records[-16:]) for event in json.loads(record)["events"]]
            audit_hash = records[-1][2] if export else None
        return {"id": key, "plan": plan, "plan_hash": digest, "state": current, "events": events, "verified": verify,
                **({"audit_hash": audit_hash} if export else {})}

    def shutdown(self):
        if self.key is not None and self.stopped is not None and not self.stopped.is_set():
            self.stop(self.key)


def verify_audit(definition, digest, checkpoint, records):
    try:
        _verify_audit(definition, digest, checkpoint, records)
    except daily.BacktestError as exc:
        if exc.status == 409:
            raise
        raise daily.BacktestError("The saved live-paper audit contains invalid policy values.", 409) from None
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError):
        raise daily.BacktestError("The saved live-paper audit contains invalid evidence.", 409) from None


def _verify_audit(definition, digest, checkpoint, records):
    previous = digest
    position, trades = None, []
    if not records or digest != daily.fingerprint(MODE, definition):
        raise daily.BacktestError("The frozen live-paper plan or audit is unavailable.", 409)
    plan = json.loads(definition)
    execution = plan["settings"]
    history_execution = "historical_paper_policy" in plan or plan.get("candle_source") == experiment.SOURCE
    if history_execution:
        intrabar = experiment.Audit(plan)
    else:
        intrabar = risk.Audit(plan) if "intrabar_risk" in plan else None
    price_key = intrabar.price_key if intrabar is not None else "observed_price"
    for seq, (key, raw, stored) in enumerate(records, 1):
        if key != seq or daily.fingerprint(previous, raw) != stored:
            raise daily.BacktestError("The saved live-paper audit failed its hash check.", 409)
        previous = stored
        snapshot = json.loads(raw)
        if intrabar is not None and intrabar.terminal_state is not None:
            intrabar.completion(snapshot)
            continue
        if history_execution:
            intrabar.begin_record(seq)
        for event in snapshot["events"]:
            if not history_execution and event["kind"] in experiment.EVIDENCE_EVENTS:
                raise daily.BacktestError("Experimental evidence requires its frozen historical paper policy.", 409)
            if intrabar is not None:
                intrabar.event(event, position)
            if event["kind"] == "entry":
                entry = event["position"]
                if not history_execution and entry.get("signal", {}).get("candle_source") == experiment.SOURCE:
                    raise daily.BacktestError("Experimental entries require their frozen historical paper policy.", 409)
                modeled = daily.modeled_buy(Decimal(entry["entry"][price_key]), Decimal(execution["slippage_per_fill"]))
                if position is not None or trades or str(modeled) != entry["modeled_entry"]:
                    raise daily.BacktestError("The saved modeled entry differs from its observed price and costs.", 409)
                position = entry
            elif event["kind"] == "exit":
                trade = event["trade"]
                if position is None:
                    raise daily.BacktestError("The saved modeled exit has no matching entry.", 409)
                if intrabar is not None:
                    expected = risk.exit_trade(plan, position, trade["exit"], trade["exit_reason"])
                else:
                    exit_price = Decimal(trade["exit"][price_key])
                    costs = daily.trade_costs(Decimal(position["entry"][price_key]), exit_price, execution)
                    expected = {**position, "exit": trade["exit"], **costs}
                if trade != expected:
                    raise daily.BacktestError("The saved modeled exit or P&L differs from the frozen costs.", 409)
                trades.append(trade)
                position = None
        if snapshot["state"]["position"] != position or snapshot["state"]["trades"] != trades:
            raise daily.BacktestError("The saved position or ledger differs from the audit.", 409)
        if intrabar is not None:
            intrabar.checkpoint(snapshot["state"])
    if daily.encode(snapshot["state"]) != checkpoint:
        raise daily.BacktestError("The saved live-paper checkpoint differs from the audit.", 409)


def dispatch(dashboard, path, request):
    action = path.removeprefix("/api/research-live-paper-")
    if action == "state" and not request:
        return dashboard.show_state()
    if action == "start":
        return dashboard.start(request)
    if set(request) == {"id"}:
        key = daily.checked_id(request["id"], "live-data paper run")
        if action == "stop":
            return dashboard.stop(key)
        if action == "reconnect":
            return dashboard.request_reconnect(key)
        if action == "export":
            return dashboard.view(key, export=True)
        if action in {"view", "status"}:
            return dashboard.view(key, verify=action == "view")
    raise daily.BacktestError("Unknown live-data paper action or fields.")
