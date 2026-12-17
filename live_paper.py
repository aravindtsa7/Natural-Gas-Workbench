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

import dhan_auth
import dhan_chart
import dhan_live_feed as wire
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


def settings(request, now):
    if set(request) - {"transport"} != FIELDS or request["confirmed"] is not True:
        raise daily.BacktestError("Complete the setup and explicitly confirm the unvalidated paper start.")
    transport = request.get("transport", wire.WEBSOCKET)
    if transport not in (wire.WEBSOCKET, wire.REST_QUOTE):
        raise daily.BacktestError("Select WebSocket or REST Quote Poll.")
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
            "max_age": age, "observation_window": window}
    if transport == wire.REST_QUOTE:
        plan.update(transport=transport, source="Dhan v2 MCX REST Quote Poll", policy=QUOTE_POLICY,
                    poll_interval_seconds=wire.QUOTE_INTERVAL)
    return contract, plan


def boundary(plan, value):
    return dt.datetime.fromisoformat(f"{plan['session']}T{value}:00+05:30")


class Observations:
    def __init__(self, plan, now):
        self.plan = plan
        self.start = boundary(plan, plan["start"])
        self.end = boundary(plan, plan["end"])
        self.cutoff = boundary(plan, plan["settings"]["cutoff"])
        self.window = dt.timedelta(seconds=plan["observation_window"])
        self.age = dt.timedelta(seconds=plan["max_age"])
        self.highest_tick = None
        self.seen = OrderedDict()
        self.checked_at = now
        self.current = None
        self.bars = []
        self.connection_ticker = False
        self.last_latency = None
        self.state = {"active": True, "feed": "Resolving exact contract", "clock": now.isoformat(), "last_trade": None,
                      "pending": None, "position": None, "trades": [], "risk_trigger": None, "connected": False,
                      "transport": {"connections": 0, "packet_types": {}, "first_ticker": None, "last_ticker": None,
                                    "last_pong": None}}
        if plan.get("transport") == wire.REST_QUOTE:
            self.state["transport"] = {"quote_responses": 0, "last_quote": None}

    def event(self, kind, reason, **fields):
        return paper.decision(kind, self.state["clock"], reason, **fields)

    def reset(self, feed, reason):
        self.current = None
        self.bars.clear()
        self.state["feed"] = feed
        return paper.cancel_pending(self.state, reason) + [self.event("feed", reason)]

    def finish(self, feed, reason):
        self.state.update(active=False, connected=False)
        return self.reset(feed, reason)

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
            events.extend(self.observe(tick, received) if tick is not None else self.check(received))
        return events + self.sample_pong(latency, received)

    def quote(self, tick, spread, received):
        events = self.check(received)
        if not self.state["active"]:
            return events
        if not self.state["connected"]:
            self.state["connected"] = True
            events.extend(self.reset("Warming up", "Exact REST quote received. Waiting for fresh trade observations."))
        previous = self.highest_tick
        if tick is not None:
            events.extend(self.observe(tick, received))
        elif self.state["feed"] != "Stale data":
            events.extend(self.reset("Stale data", "REST quote lacks a usable last trade price or timestamp. Warm-up reset."))
        transport = self.state["transport"]
        transport["quote_responses"] += 1
        accepted = self.highest_tick is not previous
        evidence = {"received_at": received.isoformat(), "trade_at": tick.traded_at.isoformat() if tick else None,
                    "accepted_trade": accepted, "bid_ask_spread_price_units": spread}
        last = transport["last_quote"]
        transport["last_quote"] = evidence
        if accepted or last is None or last["bid_ask_spread_price_units"] != spread:
            events.insert(0, self.event("quote_sample", "Received an exact-contract REST quote snapshot.", **evidence))
        return events

    def check(self, now):
        self.state["clock"] = now.isoformat()
        if not self.state["active"]:
            return []
        if now < self.checked_at:
            return self.finish("Clock unavailable", "Local IST clock moved backwards. Manual restart required.")
        self.checked_at = now
        if now.date().isoformat() != self.plan["session"] or now.date().isoformat() > self.plan["contract"]["expiry"]:
            return self.finish("Session ended", "The configured date ended or the exact contract expired.")
        if now > self.cutoff + self.window or now >= self.end:
            return self.finish("Cutoff passed", "The cutoff observation window ended. No exit price was fabricated.")
        actions = []
        if self.state["pending"] and now > dt.datetime.fromisoformat(self.state["pending"]["deadline"]):
            actions.extend(paper.cancel_pending(self.state, "No subsequent fresh observation arrived in the entry window."))
        if self.current and self.highest_tick and now - self.highest_tick.traded_at > self.age:
            actions.extend(self.reset("Stale data", "The last accepted market trade exceeded the configured age. Warm-up reset."))
        return actions

    def signal(self, minute, observed_at, tick):
        stamps = [bar[0] for bar in self.bars]
        first, i = stamps[0], len(stamps) - 1
        cutoff_index = (self.cutoff - first) // daily.MINUTE
        strategy = self.plan["strategy"]
        try:
            rule = compare.strategy_rule(strategy, stamps, cutoff_index, self.plan["session"], total_bars=cutoff_index + 1)
        except daily.BacktestError:
            return [self.event("warmup", "The frozen strategy window is unavailable in consecutive observed bars.")]
        if i < rule.first_signal:
            return [self.event("warmup", "Waiting for enough completed observed bars before a signal can qualify.")]
        self.state["feed"] = "Current observations"
        level = daily.signal_at(rule, [bar[1] for bar in self.bars], i, cutoff_index)
        if level is None:
            return [self.event("no_signal", "Completed observed bar did not qualify for an entry.")]
        evidence = daily.signal_fields(rule, stamps[i], self.bars[i][1][3], level)
        evidence.update(decided_at=observed_at.isoformat(), observed_trigger_trade_at=tick.traded_at.isoformat())
        self.state["pending"] = {"signal": evidence, "deadline": (minute + self.window).isoformat(), "minute": minute.isoformat()}
        return [self.event("signal", "Completed observed bar qualified. Waiting for a subsequent fresh observation.", signal=evidence)]

    def fill(self, minute, tick, received, *, exit_fill=False):
        state, plan = self.state, self.plan
        price = tick.price
        observation = {"trade_at": tick.traded_at.isoformat(), "observed_at": received.isoformat(), "observed_price": str(price),
                       "basis": plan["policy"]["version"]}
        if exit_fill:
            entry = state["position"]
            try:
                costs = daily.trade_costs(Decimal(entry["entry"]["observed_price"]), price, plan["settings"])
            except daily.BacktestError:
                return self.finish("Cutoff unresolved", "Modeled slippage made the observed cutoff exit invalid.")
            trade = {**entry, "exit": observation, **costs}
            state["trades"].append(trade)
            state["position"] = None
            events = [self.event("exit", "Modeled exit based on the timely observed cutoff trade.", trade=trade)]
            events.extend(paper.hit_limit(state, {"plan": plan}, trade["net_per_unit"], "realized"))
            return events + self.finish("Completed", "Configured cutoff finished the paper run.")
        pending = state["pending"]
        if pending is None or pending["minute"] != minute.isoformat() or received >= self.cutoff:
            return []
        fee, slip = (Decimal(plan["settings"][k]) for k in ("round_trip_fee", "slippage_per_fill"))
        blocked = paper.hit_limit(state, {"plan": plan}, -(fee + 2 * slip), "entry_costs")
        if blocked:
            return blocked
        position = {"signal": pending["signal"], "entry": observation, "modeled_entry": str(daily.modeled_buy(price, slip))}
        state.update(position=position, pending=None)
        return [self.event("entry", "Modeled buy from a subsequent fresh trade observation.", position=position)]

    def observe(self, tick, received):
        actions = self.check(received)
        if not self.state["active"]:
            return actions
        if tick.segment != wire.MCX or tick.security_id != self.plan["contract"]["security_id"]:
            return actions + self.finish("Unavailable", "Wrong contract or exchange segment on the market feed.")
        traded_at = tick.traded_at
        minute = traded_at.replace(second=0, microsecond=0)
        previous = self.highest_tick
        if previous and traded_at <= previous.traded_at:
            if self.seen.get(traded_at) == tick.price:
                return actions  # Duplicate cannot refresh freshness, create a signal or fill.
            if self.state["feed"] != "Timestamp rejected":
                return actions + self.reset("Timestamp rejected", "Out-of-order or ambiguous same-second trade. Warm-up reset.")
            return actions
        if received < self.start or traded_at < self.start:
            return actions
        if not dt.timedelta() <= received - traded_at <= self.age or minute != received.replace(second=0, microsecond=0):
            if self.state["feed"] != "Stale data":
                return actions + self.reset("Stale data", "Late or future market trade rejected. Warm-up reset.")
            return actions
        self.highest_tick = tick
        self.seen[traded_at] = tick.price
        if len(self.seen) > 512:
            self.seen.popitem(last=False)
        self.state["last_trade"] = {"trade_at": traded_at.isoformat(), "observed_at": received.isoformat(), "price": str(tick.price)}
        observation = {"trade_at": traded_at.isoformat(), "received_at": received.isoformat()}
        timely = received <= minute + self.window
        if self.current and self.current[0] == minute:
            bar = self.current[2]
            bar[1], bar[2], bar[3] = max(bar[1], tick.price), min(bar[2], tick.price), tick.price
            self.current[3]["last"] = observation
            self.current[3]["count"] += 1
            return actions + (self.fill(minute, tick, received) if timely else [])
        old = self.current
        contiguous = bool(old and minute - old[0] == daily.MINUTE and timely)
        if not contiguous and old:
            actions.extend(self.reset("Gap", "Missing minute or late boundary observation. Warm-up reset."))
        if minute >= self.cutoff:
            if self.state["position"] and contiguous and not old[1] and minute == self.cutoff:
                return actions + self.fill(minute, tick, received, exit_fill=True)
            return actions + self.finish("Cutoff reached", "No defensible cutoff observation for an exit. New entries are blocked.")
        self.current = (minute, not contiguous, [tick.price] * 4, {"first": observation, "last": observation, "count": 1})
        if not contiguous:
            self.state["feed"] = "Warming up"
            return actions + [self.event("warmup", "First minute discarded after start or a continuity reset.")]
        if old[1]:
            return actions
        self.bars.append((old[0], old[2]))
        actions.append(self.event("bar_completed", "Observed IST minute completed.", candle=old[0].isoformat(),
                                  prices=[str(p) for p in old[2]], observations=old[3]))
        if not (self.state["position"] or self.state["trades"] or self.state["risk_trigger"]):
            actions.extend(self.signal(minute, received, tick))
        return actions


def append(db, key, plan_hash, state, events):
    past = db.execute("select seq,digest from research_live_paper_audit where run_id=? order by seq desc limit 1", (key,)).fetchone()
    seq, previous = past or (0, plan_hash)
    record = daily.encode({"state": state, "events": events})
    db.execute("insert into research_live_paper_audit(run_id,seq,record,digest) values (?,?,?,?)",
               (key, seq + 1, record, daily.fingerprint(previous, record)))
    db.execute("update research_live_paper_runs set active=?,checkpoint=? where id=?", (int(state["active"]), daily.encode(state), key))


class Dashboard:
    def __init__(self, store, feed=None, clock=None, *, auth=None):
        self.store = store
        self.auth = auth if auth is not None else dhan_auth.DhanAuth.from_env()
        self.feed = feed if feed is not None else wire.Feed()
        self.quote_feed = wire.QuotePoll()
        self.transport_mode = "injected-test" if feed is not None else "provider"
        self.clock = clock if clock is not None else Clock()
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
                append(db, key, digest, checkpoint, paper.cancel_pending(checkpoint, reason) +
                       [paper.decision("interrupted", checkpoint["clock"], reason)])

    def start(self, request):
        now = self.clock.now()
        contract, plan = settings(request, now)
        plan["transport_mode"] = self.transport_mode
        if not self.auth.configured:
            raise daily.BacktestError("Configure Dhan authentication on the backend.", 503)
        if plan.get("transport") != wire.REST_QUOTE and not self.feed.available():
            raise daily.BacktestError("Dhan live feed unavailable. Install the supported websockets dependency.", 503)
        with self.lock:
            if self.worker is not None and self.worker.is_alive():
                raise daily.BacktestError("Stop the current paper feed and wait for it to disconnect.", 409)
            engine = Observations(plan, now)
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
        try:
            with closing(self.store.db()) as db, db:
                db.execute("begin immediate")
                owner = db.execute("select owner,active from research_live_paper_runs where id=?", (self.key,)).fetchone()
                if owner != (self.owner, 1):
                    self.engine.state.update(active=False, connected=False, feed="Interrupted", pending=None)
                    self.stopped.set()
                    return
                append(db, self.key, self.digest, self.engine.state, actions)
        except sqlite3.Error:
            # Discard speculative changes to signal, position or ledger if their journal did not commit.
            self.engine.state = json.loads(self.checkpoint)
            self.engine.state.update(active=False, connected=False, feed="Storage unavailable", pending=None)
            self.stopped.set()
            raise
        self.checkpoint = daily.encode(self.engine.state)
        if not self.engine.state["active"]:
            self.stopped.set()

    def transition(self, action):
        with self.lock:
            if not self.stopped.is_set():
                self.save(action(self.engine, self.clock.now()))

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
        while not self.stopped.is_set():
            self.transition(lambda e, now: e.check(now))
            if self.stopped.is_set():
                return
            remaining = max(retry_at, self.quote_feed.ready_at) - self.clock.monotonic()
            if remaining > 0:
                self.clock.wait(self.stopped, min(remaining, .25))
                continue
            credentials = self.auth.get(rejected=rejected)
            rejected = None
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
                    self.auth.reject(credentials)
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
                self.transition(lambda e, now: e.quote(tick, spread, received))
                failures = 0
                auth_retried = False

    def run(self, contract):
        try:
            if self.engine.plan.get("transport") == wire.REST_QUOTE:
                return self.run_quote(contract)
            self.feed.resolve(contract, dt.date.fromisoformat(self.engine.plan["session"]))
            self.transition(lambda e, now: e.check(now) + [e.event("contract_resolved", "Exact active option matched the official instrument master.")])
            attempt = 0
            rejected, auth_retried = None, False
            while not self.stopped.is_set():
                self.transition(lambda e, now: e.check(now))
                if self.stopped.is_set():
                    return
                credentials = self.auth.get(rejected=rejected)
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
                                if self.auth.get() != credentials:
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
                                            e.receive_packets(packets, received, getattr(stream, "latency", None)))
                except wire.FeedError as failure:
                    if failure.auth_rejected:
                        if not auth_retried:
                            rejected, auth_retried = credentials, True
                            self.record_failure(failure, attempt, 0)
                            continue
                        self.auth.reject(credentials)
                    delay = BACKOFF[attempt] if failure.retry and attempt < len(BACKOFF) else None
                    self.record_failure(failure, attempt, delay)
                    if delay is None or self.clock.wait(self.stopped, delay):
                        return
                    attempt += 1
                else:
                    self.transition(lambda e, now: self.change(e, now, "Reconnecting",
                                    "Dhan access token rotated. Waiting for fresh observations."))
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
                self.save(e.finish("Stopped", "Manual Stop canceled pending entries. Any open simulated position remains unresolved."))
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
    previous = digest
    position, trades = None, []
    if not records or digest != daily.fingerprint(MODE, definition):
        raise daily.BacktestError("The frozen live-paper plan or audit is unavailable.", 409)
    plan = json.loads(definition)
    execution = plan["settings"]
    for seq, (key, raw, stored) in enumerate(records, 1):
        if key != seq or daily.fingerprint(previous, raw) != stored:
            raise daily.BacktestError("The saved live-paper audit failed its hash check.", 409)
        previous = stored
        snapshot = json.loads(raw)
        for event in snapshot["events"]:
            if event["kind"] == "entry":
                entry = event["position"]
                modeled = daily.modeled_buy(Decimal(entry["entry"]["observed_price"]), Decimal(execution["slippage_per_fill"]))
                if position is not None or trades or str(modeled) != entry["modeled_entry"]:
                    raise daily.BacktestError("The saved modeled entry differs from its observed price and costs.", 409)
                position = entry
            elif event["kind"] == "exit":
                trade = event["trade"]
                if position is None:
                    raise daily.BacktestError("The saved modeled exit has no matching entry.", 409)
                exit_price = Decimal(trade["exit"]["observed_price"])
                costs = daily.trade_costs(Decimal(position["entry"]["observed_price"]), exit_price, execution)
                if trade != {**position, "exit": trade["exit"], **costs}:
                    raise daily.BacktestError("The saved modeled exit or P&L differs from the frozen costs.", 409)
                trades.append(trade)
                position = None
        if snapshot["state"]["position"] != position or snapshot["state"]["trades"] != trades:
            raise daily.BacktestError("The saved position or ledger differs from the audit.", 409)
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
