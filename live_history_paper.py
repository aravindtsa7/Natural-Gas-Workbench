"""Opt-in historical signal provenance and WebSocket execution audit."""

import datetime as dt
import struct
from decimal import Decimal

import dhan_chart
import dhan_live_feed as wire
import live_candles as candles
import live_risk as risk
import research_backtest as daily
from mcx_option_session import Candle


SOURCE = "dhan_historical_paper"
MODE = "experimental_paper"
FLAG = "NGW_EXPERIMENTAL_HISTORICAL_PAPER"
VERSION = "Historical candle signals + WebSocket paper execution v2"
RAW_BASIS = "Historical paper WebSocket trade price v1"
POLICY = {"version": VERSION, "confirmation": "two consistent post-close reads",
          "entry": "current connection, committed decision, subsequent timely trade",
          "revisions": "cancel affected pending decisions, retain and flag committed fills",
          "admission_policy": risk.ADMISSION_POLICY}
REVISION_CANCEL = "A material historical revision invalidated the pending strategy inputs."
CONTINUITY_GAP = "Missing minute or late boundary observation. Warm-up reset."
EVIDENCE_EVENTS = {"historical_snapshot", "historical_snapshot_failed", "historical_signal_rejected",
                   "historical_entry_rejected", "historical_signal_commit"}


def current_reference(sample, ready_after, now, age, cutoff):
    return (sample is not None and risk.current_trade(sample, ready_after, age, cutoff)
            and dt.datetime.fromisoformat(sample["evaluated_at"]) <= now < cutoff
            and now - dt.datetime.fromisoformat(sample["trade_at"]) <= age)


def row(candle):
    return [*map(str, candle.prices), str(candle.raw_volume)] if candle is not None else None


def dependencies(history, bars):
    return [{"minute": stamp.isoformat(), "available_at": history.versions[stamp].stabilized_at.isoformat(),
             "prices": list(map(str, prices)), "volume": str(history.versions[stamp].candle.raw_volume),
             "confirmed_by": list(history.versions[stamp].confirmations),
             "row_response_id": history.versions[stamp].row_response}
            for stamp, prices in bars]


def signal_version(rows):
    return tuple((row["minute"], tuple(row["confirmed_by"]), tuple(row["prices"])) for row in rows)


def signal_availability(rows):
    return max((row["available_at"] for row in rows), key=dt.datetime.fromisoformat)


def affected(signal, material):
    return [row["minute"] for row in signal["strategy_candles"] if row["minute"] in material]


def snapshot(batch, changes):
    # An omitted row retains its value from the preceding response. A null row was missing.
    return {"requested_at": batch.requested_at.isoformat(), "date_only": batch.date_only,
            "rows": {change.minute.isoformat(): row(change.current) for change in changes
                     if change.kind != "stabilized"}}


class Audit(risk.Audit):
    """Replay history from recorded response deltas, independently of signal events."""

    observation_basis = RAW_BASIS

    def validate_plan(self, plan):
        risk.require(plan["candle_source"] == SOURCE and plan["history_mode"] == MODE
                     and plan["historical_paper_policy"] == POLICY and plan.get("transport", wire.WEBSOCKET) == wire.WEBSOCKET
                     and plan["history_signal_window_seconds"] == min(plan["observation_window"],
                                                                      candles.HISTORY_MAX_SIGNAL_WINDOW_SECONDS)
                     and plan["history_poll_interval_seconds"] == candles.HISTORY_POLL_SECONDS)

    def __init__(self, plan):
        super().__init__(plan)
        risk.require(self.transactional)
        self.signal_window = dt.timedelta(seconds=plan["history_signal_window_seconds"])
        self.history = candles.HistoricalCandles()
        self.rows = {}
        self.reference = None
        self.invalid_signal = False
        self.revised_inputs = set()
        self.unreported_revision = []
        self.revisions = []
        self.started_at = None
        self.response_id = self.observation_id = 0
        self.rejected_observation = self.signal_record = self.signal_commit = None

    def begin_record(self, seq):
        self.record = seq
        self.frame_response = None
        self.frame_observed = False

    def historical_snapshot(self, event, position):
        requested = dt.datetime.fromisoformat(event["requested_at"])
        available = dt.datetime.fromisoformat(event["at"])
        response_id = self.response_id + 1
        risk.require(self.started_at <= requested <= available < self.cutoff
                     and (self.processing_high is None or available >= self.processing_high)
                     and type(event["date_only"]) is bool and not self.unreported_revision and not self.revisions
                     and self.frame_response is None and not self.frame_observed
                     and event["response_id"] == response_id and event["contract"] == self.plan["contract"])
        for minute, values in event["rows"].items():
            stamp = dt.datetime.fromisoformat(minute)
            risk.require(stamp == candles.minute_of(stamp) and self.start <= stamp < self.cutoff
                         and stamp + daily.MINUTE <= requested)
            if values is None:
                risk.require(stamp in self.rows)
                del self.rows[stamp]
            else:
                opening, high, low, close, volume = map(Decimal, values)
                risk.require(all(price.is_finite() and 0 <= price < risk.MAX_PRICE for price in (opening, high, low, close))
                             and low <= min(opening, close) <= max(opening, close) <= high
                             and volume.is_finite() and volume >= 0)
                previous = self.rows.get(stamp)
                supplied = Candle(stamp, (opening, high, low, close), volume)
                risk.require(previous != supplied)
                self.rows[stamp] = supplied
        changes = self.history.ingest(dhan_chart.IntradayBatch(list(self.rows.values()), requested, event["date_only"]),
                                      available, self.start, self.cutoff, response_id=response_id)
        risk.require(changes is not None)
        self.response_id = self.frame_response = response_id
        material = {change.minute.isoformat() for change in changes if change.kind == "material_revision"}
        self.revisions = [(change.minute.isoformat(), change.kind == "material_revision", row(change.previous),
                           row(change.current)) for change in changes
                          if change.kind in ("material_revision", "volume_revision")]
        if self.signal and affected(self.signal, material):
            self.invalid_signal = True
        if position:
            self.unreported_revision = affected(position["signal"], material)
        self.processing_high = available

    def historical_signal(self, event, position):
        signal = event["signal"]
        decided = dt.datetime.fromisoformat(signal["decided_at"])
        available = self.history.last_response
        risk.require(self.frame_response is not None and signal["historical_response_id"] == self.frame_response
                     and available is not None and event["at"] == signal["decided_at"] and self.connected
                     and self.cutoff_observed_at is None and position is None and self.last_exit is None
                     and self.signal is None and self.loss_gate is None and not self.invalid_signal
                     and current_reference(self.reference, self.ready_after, decided, self.age, self.cutoff))
        minute = candles.minute_of(available)
        target = minute - daily.MINUTE
        risk.require(available <= decided <= minute + self.signal_window and self.started_at <= minute < self.cutoff)
        bars = self.history.ending_at(target)
        risk.require(bool(bars))
        outcome, expected = candles.evaluate(self.plan, self.cutoff, bars)
        rows = dependencies(self.history, bars)
        risk.require(outcome == "signal" and self.history.first_evaluation(target, signal_version(rows)))
        expected.update(candle_source=SOURCE, candle_available_at=signal_availability(rows), strategy_candles=rows,
                        historical_response_at=available.isoformat(), reference=self.reference, decided_at=event["at"],
                        entry_deadline=(minute + self.signal_window).isoformat(), historical_response_id=self.frame_response)
        risk.require(signal == expected)
        self.signal_record = self.record
        self.signal_commit = None

    def observe(self, event, position):
        risk.require(self.frame_response is None and type(event["observation"]["observation_id"]) is int
                     and event["observation"]["observation_id"] == self.observation_id + 1)
        super().observe(event, position)
        self.frame_observed = True
        self.observation_id += 1
        raw = Decimal(event["observation"]["observed_price"])
        binary32, = struct.unpack("<f", struct.pack("<f", float(raw)))
        risk.require(Decimal.from_float(binary32) == raw)

    def entry_timing(self, event, sample, signal):
        decided, minute = map(dt.datetime.fromisoformat, (signal["decided_at"], signal["signal_completed"]))
        traded, received, evaluated = map(dt.datetime.fromisoformat, (
            sample["trade_at"], sample["observed_at"], sample["evaluated_at"]))
        committed = dt.datetime.fromisoformat(event["signal_commit_observed_at"])
        filled = dt.datetime.fromisoformat(event["fill_decided_at"])
        risk.require(self.signal_commit is not None and self.frame_observed and self.record > self.signal_record + 1
                     and self.signal_commit["signal_record"] == self.signal_record
                     and event["signal_response_id"] == self.signal_commit["response_id"] == signal["historical_response_id"]
                     and event["signal_commit_observed_at"] == self.signal_commit["observed_at"]
                     and event["observation_id"] == sample["observation_id"] != self.rejected_observation
                     and not self.invalid_signal and self.connected and sample["generation"] == signal["reference"]["generation"]
                     and minute <= decided <= committed < traded <= received <= evaluated <= filled <= minute + self.signal_window
                     and filled < self.cutoff and filled - traded <= self.age and candles.minute_of(traded) == minute
                     and self.processing_high <= filled and event["at"] == event["fill_decided_at"])
        self.processing_high = filled
        return event["fill_decided_at"]

    def commit_return(self, event):
        observed = dt.datetime.fromisoformat(event["observed_at"])
        risk.require(self.signal is not None and self.signal_committed and self.signal_commit is None
                     and self.frame_response is None and not self.frame_observed and self.record == self.signal_record + 1
                     and event["signal_record"] == self.signal_record
                     and event["response_id"] == self.signal["historical_response_id"]
                     and event["at"] == event["observed_at"] and self.processing_high <= observed
                     and (observed < self.cutoff or self.cutoff_observed_at is not None))
        self.processing_high = observed
        self.signal_commit = {key: event[key] for key in ("response_id", "signal_record", "observed_at")}

    def entry_rejection(self, event):
        sample = event["observation"]
        risk.require(self.signal is not None and self.signal_committed and self.frame_observed
                     and event["signal_response_id"] == self.signal["historical_response_id"]
                     and event["deadline"] == self.signal["entry_deadline"] and self.sample == sample
                     and event["observation_id"] == sample["observation_id"] != self.rejected_observation)
        traded = dt.datetime.fromisoformat(sample["trade_at"])
        if event["rejection"] == "before_commit":
            risk.require(event["at"] == sample["observed_at"] and (self.signal_commit is None
                         or traded <= dt.datetime.fromisoformat(self.signal_commit["observed_at"])
                         or sample["generation"] != self.signal["reference"]["generation"]))
        else:
            at = dt.datetime.fromisoformat(event["at"])
            risk.require(event["rejection"] == "late_or_stale" and self.processing_high <= at
                         and (at > dt.datetime.fromisoformat(event["deadline"])
                              or self.cutoff_observed_at is not None or at - traded > self.age))
            self.processing_high = at
        self.rejected_observation = sample["observation_id"]

    def event(self, event, position):
        kind = event["kind"]
        risk.require((self.started_at is None) == (kind == "start"))
        # Base lifecycle gates must run before applying historical events.
        if kind == "signal":
            self.historical_signal(event, position)
        super().event(event, position)
        if kind == "start":
            self.started_at = dt.datetime.fromisoformat(event["at"])
            risk.require(self.started_at.date().isoformat() == self.plan["session"] and self.started_at < self.cutoff)
            self.processing_high = self.started_at
        elif kind == "historical_snapshot":
            self.historical_snapshot(event, position)
        elif kind == "historical_signal_commit":
            self.commit_return(event)
        elif kind == "historical_entry_rejected":
            self.entry_rejection(event)
        elif kind == "historical_snapshot_failed":
            at = dt.datetime.fromisoformat(event["at"])
            risk.require(at < self.cutoff and (self.processing_high is None or self.processing_high <= at))
            self.history.break_confirmation()
            self.processing_high = at
        elif kind == "historical_revision":
            previous = event["previous_prices"]
            prices = event["prices"]
            evidence = (event["candle"], event["material"],
                        None if previous is None else [*previous, event["previous_volume"]],
                        None if prices is None else [*prices, event["volume"]])
            risk.require(bool(self.revisions) and self.revisions.pop(0) == evidence)
        elif kind == "historical_fill_invalidated":
            risk.require(position is not None and bool(self.unreported_revision)
                         and event["affected_candles"] == self.unreported_revision
                         and event["original_entry"] == position["entry"]
                         and event["original_decision_at"] == position["signal"]["decided_at"])
            self.revised_inputs.update(self.unreported_revision)
            self.unreported_revision = []
        elif kind == "entry_cancelled":
            if self.invalid_signal:
                risk.require(event["reason"] == REVISION_CANCEL)
            self.invalid_signal = False
        elif kind in {"feed", "risk_feed", "interrupted"}:
            self.reference = None
            if kind != "feed" or event["reason"] != CONTINUITY_GAP:
                risk.require(self.signal is None)
        elif kind == "risk_observation":
            risk.require(self.connected)
            self.reference = event["observation"]

    def checkpoint(self, state):
        super().checkpoint(state)
        history = state["history"]
        stable = [stamp for stamp in self.history.versions if self.history.stable_trade(stamp)]
        latest = max(stable, default=None)
        available = self.history.versions[latest].stabilized_at.isoformat() if latest else None
        risk.require(not self.invalid_signal and not self.unreported_revision and not self.revisions
                     and history["candles"] == len(stable) and history["latest"] == (latest.isoformat() if latest else None)
                     and history["latest_available_at"] == available
                     and history["signal_commit"] == self.signal_commit
                     and history["revised_inputs"] == sorted(self.revised_inputs)
                     and history["invalidated_fill"] is bool(self.revised_inputs))
