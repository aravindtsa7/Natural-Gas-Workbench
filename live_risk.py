"""Versioned stop and target policy for Live-Data Paper."""

import datetime as dt
import struct
from collections import OrderedDict
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, localcontext

import dhan_chart
import dhan_live_feed as wire
import research_backtest as daily


VERSION = "Intrabar sampled trade grid v1"
ADMISSION_POLICY = "Pre-cutoff transaction admission v1"
MANUAL_STOP_REASON = "Manual Stop canceled pending entries. Any open simulated position remains unresolved."
TERMINAL_FEEDS = frozenset({"Clock unavailable", "Session ended", "Cutoff passed", "Cutoff unresolved",
                            "Cutoff reached", "Unavailable", "Stopped", "Interrupted", "Completed"})
LEGS = ("stop_loss", "take_profit")
MAX_PRICE = Decimal("1000000000")


def parse_config(value):
    if value is None:
        return None
    if not isinstance(value, dict) or set(value) != set(LEGS):
        raise daily.BacktestError("Specify stop-loss and take-profit, using a disabled value for each unused leg.")
    result = {}
    for name, leg in value.items():
        if leg is None:
            result[name] = None
            continue
        if not isinstance(leg, dict) or set(leg) != {"unit", "value"} or leg["unit"] not in ("points", "percent"):
            raise daily.BacktestError("Choose fixed premium points or percentage for each enabled risk leg.")
        amount = daily.cost(leg["value"], "risk distance")
        if Decimal(amount) <= 0 or (name == "stop_loss" and leg["unit"] == "percent" and Decimal(amount) >= 100):
            raise daily.BacktestError("Risk distances must be positive and a percentage stop must be below 100%.")
        result[name] = {"unit": leg["unit"], "value": amount}
    return result if any(result.values()) else None


def freeze(config, metadata):
    if metadata != dhan_chart.tick_metadata(metadata["raw_paise"]):
        raise daily.BacktestError("The frozen Dhan tick metadata is inconsistent.")
    increment = Decimal(metadata["price_increment"])
    for leg in config.values():
        if leg is not None and leg["unit"] == "points" and Decimal(leg["value"]) % increment:
            raise daily.BacktestError("Fixed risk distances must be exact multiples of the verified tick size.")
    return {"version": VERSION, "tick": metadata, **config}


def decimal_text(value):
    return format(value.normalize(), "f")


def grid_price(raw, plan):
    if not raw.is_finite() or not 0 < raw < MAX_PRICE:
        return None
    increment = Decimal(plan["intrabar_risk"]["tick"]["price_increment"])
    with localcontext() as context:
        context.prec = max(28, 12 - raw.as_tuple().exponent)
        lower = (raw / increment).to_integral_value(rounding=ROUND_FLOOR) * increment
        if plan.get("transport") == wire.REST_QUOTE:
            return decimal_text(lower) if lower == raw else None
        encoded = struct.pack("<f", float(raw))
        if Decimal.from_float(struct.unpack("<f", encoded)[0]) != raw:
            return None
        nearby = (lower - increment, lower, lower + increment)
        candidates = [p for p in nearby if struct.pack("<f", float(p)) == encoded]
        if len(candidates) != 1 or not 0 < candidates[0] < MAX_PRICE:
            return None
        # When raw lies between grid points, lower + 2 ticks may also encode
        # to the same float at large premiums.
        if struct.pack("<f", float(lower + increment * 2)) == encoded:
            return None
        return decimal_text(candidates[0])


def position_levels(config, reference, activated_at, generation):
    price = Decimal(reference)
    increment = Decimal(config["tick"]["price_increment"])
    result = {"reference_price": reference, "activated_at": activated_at,
              "generation": generation, "stop_loss": None, "take_profit": None}
    with localcontext() as context:
        context.prec = 40
        for name in LEGS:
            leg = config[name]
            if leg is None:
                continue
            distance = Decimal(leg["value"])
            if leg["unit"] == "percent":
                distance = price * distance / 100
            requested = price - distance if name == "stop_loss" else price + distance
            level = (requested / increment).to_integral_value(rounding=ROUND_CEILING) * increment
            if (distance < increment or not 0 < level < MAX_PRICE
                    or (name == "stop_loss" and not level < price)
                    or (name == "take_profit" and not level > price)):
                raise daily.BacktestError("The sampled entry price cannot support the configured stop or target.")
            result[name] = {"price": decimal_text(level), "requested_distance": decimal_text(distance),
                            "effective_distance": decimal_text(abs(level - price))}
    return result


def crossing(levels, normalized_price):
    price = Decimal(normalized_price)
    if levels["stop_loss"] and price <= Decimal(levels["stop_loss"]["price"]):
        return "stop_loss"
    if levels["take_profit"] and price >= Decimal(levels["take_profit"]["price"]):
        return "take_profit"
    return None


def current_trade(sample, boundary, age, cutoff):
    traded, received, evaluated = (dt.datetime.fromisoformat(sample[key])
                                   for key in ("trade_at", "observed_at", "evaluated_at"))
    return (boundary is not None and dt.datetime.fromisoformat(boundary) < traded <= received <= evaluated < cutoff
            and evaluated - traded <= age)


def exit_candidate(position, sample, boundary, age, cutoff):
    if sample["normalized_price"] is None or not current_trade(sample, boundary, age, cutoff):
        return None
    activation = dt.datetime.fromisoformat(position["intrabar"]["activated_at"])
    if dt.datetime.fromisoformat(sample["trade_at"]) <= activation:
        return None
    return crossing(position["intrabar"], sample["normalized_price"])


def exit_trade(plan, position, sample, reason):
    key = "normalized_price" if "intrabar_risk" in plan else "observed_price"
    costs = daily.trade_costs(Decimal(position["entry"][key]), Decimal(sample[key]), plan["settings"])
    return {**position, "exit": sample, **costs, "exit_reason": reason}


def unresolved(state, reason):
    if state.get("intrabar") is not None and state["position"] is not None:
        state["intrabar"].update(status="unresolved", unresolved_reason=reason)


def require(condition):
    if not condition:
        raise daily.BacktestError("The saved intrabar audit failed its policy checks.", 409)


class Audit:
    """Reconstruct execution gates from journal inputs, without a live engine."""

    observation_basis = VERSION

    def validate_plan(self, plan):
        require(plan.get("candle_source") == "observed" and isinstance(plan.get("intrabar_risk"), dict))

    def __init__(self, plan):
        self.validate_plan(plan)
        rule = plan.get("intrabar_risk")
        self.risk_enabled = rule is not None
        self.transactional = self.validate_risk(rule) if self.risk_enabled else True
        self.price_key = "normalized_price" if self.risk_enabled else "observed_price"
        if self.risk_enabled:
            self.observation_basis = VERSION
        self.plan = plan
        self.start = dt.datetime.fromisoformat(f"{plan['session']}T{plan['start']}:00+05:30")
        self.cutoff = dt.datetime.fromisoformat(f"{plan['session']}T{plan['settings']['cutoff']}:00+05:30")
        self.end = dt.datetime.fromisoformat(f"{plan['session']}T{plan['end']}:00+05:30")
        self.age = dt.timedelta(seconds=plan["max_age"])
        self.window = dt.timedelta(seconds=plan["observation_window"])
        self.generation = 0
        self.ready_after = None
        self.highest = self.minute = None
        self.seen = OrderedDict()
        self.continuous = False
        self.sample = self.signal = None
        self.signal_committed = False
        self.proposal = self.rejection = None
        self.last_exit = self.loss_gate = None
        self.monitoring = False
        self.recovering = False
        self.connected = False
        self.terminal_reason = None
        self.terminal_feed = None
        self.require_terminal = False
        self.terminal_event = False
        self.terminal_state = None
        self.cutoff_observed_at = None
        self.processing_high = None
        self.before_clock_failure = False
        self.admitted_at = None
        self.completion_recorded = False
        self.signal_window = self.window

    def validate_risk(self, rule):
        config = parse_config({name: rule[name] for name in LEGS})
        require(config is not None)
        expected = freeze(config, rule["tick"])
        transactional = "admission_policy" in rule
        if transactional:
            expected["admission_policy"] = ADMISSION_POLICY
        require(expected == rule)
        return transactional

    def observe(self, event, position):
        require(self.rejection is None)
        sample = event["observation"]
        traded, received, evaluated = map(dt.datetime.fromisoformat, (
            sample["trade_at"], sample["observed_at"], sample["evaluated_at"]))
        minute = traded.replace(second=0, microsecond=0)
        require(event["at"] == sample["observed_at"] and sample["generation"] == self.generation
                and sample["security_id"] == self.plan["contract"]["security_id"]
                and sample["segment"] == wire.MCX and sample["basis"] == self.observation_basis)
        require(self.start <= traded <= received < self.end and received <= self.cutoff + self.window
                and minute == received.replace(second=0, microsecond=0) and received - traded <= self.age
                and (self.highest is None or self.highest < traded))
        raw = Decimal(sample["observed_price"])
        require(raw.is_finite() and 0 < raw < MAX_PRICE)
        if self.risk_enabled:
            require(grid_price(raw, self.plan) == sample["normalized_price"])
        if self.highest is not None and received - self.highest > self.age:
            self.minute, self.continuous = None, False
        self.highest, self.sample = traded, sample
        self.seen[traded] = raw
        if len(self.seen) > 512:
            self.seen.popitem(last=False)
        adjacent = self.minute is not None and minute - self.minute == daily.MINUTE and received <= minute + self.window
        floor = dt.datetime.fromisoformat(sample["clock_floor_at"]) if self.transactional else received
        require(floor >= received and (self.processing_high is None or floor >= self.processing_high))
        if self.transactional:
            require(max(floor, evaluated) < self.cutoff or self.cutoff_observed_at is not None)
            self.processing_high = max(floor, evaluated)
        if evaluated < floor:
            if self.transactional:
                self.require_terminal = True
            return
        if minute >= self.cutoff:
            reason = "cutoff" if position and minute == self.cutoff and adjacent and self.continuous else None
        else:
            if self.minute != minute:
                self.minute, self.continuous = minute, adjacent
            reason = None
            if position and self.proposal is None and self.cutoff_observed_at is None:
                if sample[self.price_key] is not None and current_trade(
                        sample, self.ready_after, self.age, self.cutoff):
                    self.monitoring = True
                    self.recovering = False
                if self.risk_enabled:
                    reason = exit_candidate(position, sample, self.ready_after, self.age, self.cutoff)
        if reason is None:
            return
        if sample[self.price_key] is None:
            self.rejection = (sample, reason, "off_grid")
            return
        try:
            self.proposal = exit_trade(self.plan, position, sample, reason)
        except daily.BacktestError:
            self.rejection = (sample, reason, "unmodelable_price")

    def entry(self, event):
        position = event["position"]
        sample, signal = position["entry"], position["signal"]
        require(self.sample == sample and self.signal == signal and self.signal_committed
                and sample[self.price_key] is not None
                and self.cutoff_observed_at is None and not self.require_terminal
                and current_trade(sample, self.ready_after, self.age, self.cutoff))
        activated_at = self.entry_timing(event, sample, signal)
        require(self.loss_gate is None)
        fee, slip = (Decimal(self.plan["settings"][key]) for key in ("round_trip_fee", "slippage_per_fill"))
        require(fee + 2 * slip < Decimal(self.plan["risk"]["loss_limit"]))
        if self.risk_enabled:
            require(position["intrabar"] == position_levels(self.plan["intrabar_risk"], sample["normalized_price"],
                                                            activated_at, self.generation))
        else:
            require("intrabar" not in position)
        self.monitoring = True
        self.recovering = False
        self.signal = None

    def entry_timing(self, event, sample, signal):
        decided, minute, trigger = map(dt.datetime.fromisoformat, (
            signal["decided_at"], signal["signal_completed"], signal["observed_trigger_trade_at"]))
        traded, received, evaluated = map(dt.datetime.fromisoformat, (
            sample["trade_at"], sample["observed_at"], sample["evaluated_at"]))
        require(minute <= decided < traded <= received <= minute + self.window
                and received <= evaluated and (self.transactional or evaluated <= minute + self.window)
                and trigger < traded and traded.replace(second=0, microsecond=0) == minute)
        return sample["evaluated_at"]

    def exit(self, event):
        trade = event["trade"]
        require(self.last_exit is None and self.proposal == trade and not self.require_terminal)
        if trade["exit_reason"] == "cutoff":
            require("admitted_at" not in event and event["at"] == trade["exit"]["observed_at"])
        else:
            admitted = dt.datetime.fromisoformat(event["admitted_at"])
            require(event["at"] == event["admitted_at"]
                    and dt.datetime.fromisoformat(trade["exit"]["evaluated_at"]) <= admitted < self.cutoff)
            if self.transactional:
                require(set(event) == {"kind", "at", "reason", "trade", "decision_at", "admitted_at"}
                        and event["decision_at"] == trade["exit"]["evaluated_at"]
                        and self.cutoff_observed_at is None and not self.before_clock_failure
                        and self.processing_high <= admitted)
                self.admitted_at = event["admitted_at"]
            self.ready_after = None
        self.connected = False
        self.terminal_feed = "Completed"
        self.last_exit, self.proposal = trade, None

    def rejected(self, event):
        observation, reason, rejection = event["observation"], event["exit_reason"], event["rejection"]
        if self.rejection is not None:
            require(self.rejection == (observation, reason, rejection))
            self.rejection = None
            return
        require(self.proposal is not None and reason != "cutoff"
                and (observation, reason) == (self.proposal["exit"], self.proposal["exit_reason"]))
        if rejection == "terminal_before_commit":
            require(bool(self.terminal_reason))
            self.require_terminal, self.proposal = True, None
            return
        attempted, checked, evaluated = map(dt.datetime.fromisoformat, (
            event["admission_attempted_at"], event["admission_checked_at"], observation["evaluated_at"]))
        if rejection == "cutoff_before_commit":
            require(evaluated <= attempted <= checked and checked >= self.cutoff
                    and (not self.transactional or self.cutoff_observed_at is not None))
        else:
            require(rejection == "clock_unavailable" and
                    (self.before_clock_failure if self.transactional else checked < attempted or attempted < evaluated))
        self.proposal = None

    def rejected_input(self, event, position):
        traded, received = map(dt.datetime.fromisoformat, (event["trade_at"], event["observed_at"]))
        raw = Decimal(event["observed_price"])
        require(position is not None and event["at"] == event["observed_at"] and event["generation"] == self.generation
                and raw.is_finite() and 0 < raw < MAX_PRICE)
        freshness = "fresh"
        if min(traded, received) < self.start:
            freshness = "before_start"
        elif traded > received:
            freshness = "future"
        elif received - traded > self.age:
            freshness = "stale"
        elif traded.replace(second=0, microsecond=0) != received.replace(second=0, microsecond=0):
            freshness = "cross_minute"
        outcome = freshness
        if self.highest is not None and traded <= self.highest:
            outcome = "duplicate" if self.seen.get(traded) == raw else "timestamp_rejected"
        require(outcome != "fresh" and event["outcome"] == outcome and event["freshness"] == freshness)

    def event(self, event, position):
        kind = event["kind"]
        require(kind != "risk_commit_completion")
        if self.terminal_event:
            # The terminal transaction can finish documenting a discarded crossing.
            require(kind == "risk_rejected" and (event["rejection"] == "terminal_before_commit" or
                    (event["rejection"] == "clock_unavailable" and self.before_clock_failure)))
        if self.last_exit is not None:
            require(kind == "loss_gate" or (kind == "feed" and self.last_exit["exit_reason"] == "cutoff"))
        if kind == "risk_feed":
            boundary = dt.datetime.fromisoformat(event["ready_after"])
            at = dt.datetime.fromisoformat(event["at"])
            require(event["generation"] == self.generation + 1 and boundary <= at
                    and (self.plan.get("transport") == wire.REST_QUOTE or boundary == at))
            self.generation, self.ready_after = event["generation"], event["ready_after"]
            self.recovering = self.transactional and position is not None and self.cutoff_observed_at is None
        elif kind == "feed":
            self.minute, self.continuous = None, False
            self.monitoring = False
            self.recovering = False
            disconnected = event["risk_disconnected"]
            if self.transactional:
                terminal = event["risk_terminal"]
                require(type(terminal) is bool and type(disconnected) is bool)
                # A Manual Stop is terminal even when its recorded flag is inconsistent.
                manual_stop = event["reason"] == MANUAL_STOP_REASON
                require(not (manual_stop or self.require_terminal or self.last_exit is not None) or terminal)
                require(not terminal or disconnected)
                if terminal:
                    self.terminal_event = True
                    if manual_stop:
                        require(self.terminal_feed is None)
                        self.terminal_feed = "Stopped"
            self.connected = not disconnected
            if disconnected:
                self.ready_after = None
                self.terminal_reason = event["reason"]
        elif kind == "interrupted":
            self.connected = False
            self.ready_after = None
            self.terminal_reason = event["reason"]
            self.terminal_event = True
            self.terminal_feed = "Interrupted"
        elif kind == "risk_cutoff_observed":
            require(self.transactional and self.cutoff_observed_at is None and
                    dt.datetime.fromisoformat(event["at"]) >= self.cutoff)
            self.cutoff_observed_at = event["at"]
            self.monitoring = self.recovering = False
        elif kind == "risk_clock_rollback":
            previous = dt.datetime.fromisoformat(event["previous_at"])
            require(self.transactional and dt.datetime.fromisoformat(event["at"]) < previous
                    and (self.processing_high is None or self.processing_high <= previous))
            self.before_clock_failure = self.require_terminal = True
            self.terminal_feed = "Clock unavailable"
        elif kind == "risk_observation":
            self.observe(event, position)
        elif kind == "risk_input_rejected":
            self.rejected_input(event, position)
        elif kind == "signal":
            self.signal = event["signal"]
            self.signal_committed = False
            if self.transactional:
                decided = dt.datetime.fromisoformat(self.signal["decided_at"])
                require(decided < self.cutoff and (self.processing_high is None or self.processing_high <= decided))
                self.processing_high = decided
        elif kind == "entry_cancelled":
            self.signal = None
        elif kind == "entry":
            self.entry(event)
        elif kind == "exit":
            self.exit(event)
        elif kind == "risk_rejected":
            self.rejected(event)
        elif kind == "loss_gate":
            phase = event["phase"]
            require(self.loss_gate is None and phase in ("entry_costs", "realized"))
            fee, slip = (Decimal(self.plan["settings"][key]) for key in ("round_trip_fee", "slippage_per_fill"))
            net = -(fee + 2 * slip) if phase == "entry_costs" else Decimal(self.last_exit["net_per_unit"])
            require(Decimal(event["net_per_unit"]) == net and net <= -Decimal(self.plan["risk"]["loss_limit"]))
            self.loss_gate = event

    def checkpoint(self, state):
        require(self.proposal is None and self.rejection is None and state["risk_trigger"] == self.loss_gate)
        require(not self.require_terminal or not state["active"])
        if self.last_exit is not None:
            limit_hit = Decimal(self.last_exit["net_per_unit"]) <= -Decimal(self.plan["risk"]["loss_limit"])
            require(bool(self.loss_gate) == limit_hit)
        pending = state["pending"]
        require(self.signal == (pending["signal"] if pending else None))
        if pending:
            minute = dt.datetime.fromisoformat(self.signal["signal_completed"])
            require(pending["minute"] == minute.isoformat() and pending["deadline"] == (minute + self.signal_window).isoformat())
        self.signal_committed = self.signal is not None
        intrabar = state["intrabar"]
        require(intrabar["generation"] == self.generation and intrabar["ready_after"] == self.ready_after)
        if self.transactional:
            terminal = self.terminal_event or self.last_exit is not None
            feed = state["feed"]
            require(intrabar["cutoff_observed_at"] == self.cutoff_observed_at and
                    state["active"] is (not terminal) and state["connected"] is self.connected and
                    terminal == (feed in TERMINAL_FEEDS))
            if terminal:
                require(state["connected"] is False and pending is None and intrabar["ready_after"] is None)
                if self.terminal_feed is not None:
                    require(feed == self.terminal_feed)
                else:
                    require(feed not in {"Stopped", "Interrupted", "Completed"})
        if state["position"]:
            if state["active"]:
                status = "monitoring" if self.monitoring else "recovering" if self.recovering else "suspended"
                require(intrabar["status"] == status
                        and intrabar["unresolved_reason"] is None)
            else:
                require(intrabar["status"] == "unresolved" and bool(self.terminal_reason)
                        and intrabar["unresolved_reason"] == self.terminal_reason)
        elif state["trades"]:
            require(intrabar["status"] == "closed" and not state["active"])
        else:
            require(intrabar["status"] == "waiting" and intrabar["unresolved_reason"] is None)
        if not state["active"]:
            self.terminal_state = state

    def completion(self, snapshot):
        require(self.transactional and self.admitted_at is not None and not self.completion_recorded
                and snapshot["state"] == self.terminal_state and len(snapshot["events"]) == 1)
        event = snapshot["events"][0]
        require(set(event) == {"kind", "at", "reason", "admitted_at", "commit_call_elapsed_ns"}
                and event["kind"] == "risk_commit_completion" and event["admitted_at"] == self.admitted_at
                and dt.datetime.fromisoformat(event["at"]).utcoffset() is not None
                and type(event["commit_call_elapsed_ns"]) is int and event["commit_call_elapsed_ns"] >= 0)
        self.completion_recorded = True
