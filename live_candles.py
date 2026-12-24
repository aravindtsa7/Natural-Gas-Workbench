"""Candle sources and opt-in coverage diagnostics for live paper research."""

import datetime as dt
from collections import Counter
from dataclasses import dataclass

from mcx_option_session import Candle
import research_backtest as daily
import strategy_compare as compare


OBSERVED = "observed"
HISTORICAL = "dhan_historical"
HISTORY_POLL_SECONDS = 1.0
HISTORY_MAX_SIGNAL_WINDOW_SECONDS = 5


def minute_of(timestamp):
    return timestamp.replace(second=0, microsecond=0)


class SampledCandles:
    """Accumulate trade samples under the existing observed-candle continuity policy."""

    def __init__(self):
        self.reset()

    def reset(self):
        self.current = None
        self.completed = []

    def opening(self, minute, tick, received, *, discard):
        prior = self.current
        observation = {"trade_at": tick.traded_at.isoformat(), "received_at": received.isoformat()}
        self.current = (minute, discard, [tick.price] * 4, {"first": observation, "last": observation, "count": 1})
        if prior and not discard and not prior[1]:
            self.completed.append((prior[0], prior[2]))
            return prior
        return None

    def add(self, tick, received):
        _, _, prices, evidence = self.current
        prices[1], prices[2], prices[3] = max(prices[1], tick.price), min(prices[2], tick.price), tick.price
        evidence["last"] = {"trade_at": tick.traded_at.isoformat(), "received_at": received.isoformat()}
        evidence["count"] += 1


def traded(candle):
    return candle is not None and candle.raw_volume > 0 and min(candle.prices) > 0


@dataclass
class HistoricalVersion:
    candle: Candle | None
    first_visible_at: dt.datetime
    state: str
    stabilized_at: dt.datetime | None = None
    confirmation_started: bool = True
    first_response: int | None = None
    confirmations: tuple[int, int] | None = None
    row_response: int | None = None


@dataclass(frozen=True)
class HistoricalChange:
    minute: dt.datetime
    kind: str
    previous: Candle | None
    current: Candle | None


class HistoricalCandles:
    """Track post-close snapshots. Two consistent reads are a research heuristic."""

    def __init__(self):
        self.versions = {}
        self.last_request = None
        self.last_response = None
        self.evaluation_minute = None
        self.evaluations = set()

    def ingest(self, batch, available_at, start, cutoff, *, response_id=None):
        requested = batch.requested_at
        if requested > available_at or (self.last_request is not None
                and (requested <= self.last_request or requested < self.last_response)):
            return None
        self.last_request, self.last_response = requested, available_at
        closed = {c.timestamp: c for c in batch.candles if start <= c.timestamp < cutoff
                  and c.timestamp + daily.MINUTE <= requested}
        changes = []
        for minute in sorted(closed.keys() | self.versions.keys()):
            candle = closed.get(minute)
            version = self.versions.get(minute)
            if version is None:
                self.versions[minute] = HistoricalVersion(candle, available_at, "provisional",
                                                          first_response=response_id, row_response=response_id)
                changes.append(HistoricalChange(minute, "first_visible", None, candle))
                continue
            previous = version.candle
            if previous != candle:
                version.candle = candle
                version.row_response = response_id
                if (previous is None or candle is None or previous.prices != candle.prices
                        or traded(previous) != traded(candle)):
                    version.state, version.stabilized_at = "revised", None
                    version.confirmation_started = candle is not None
                    version.first_response = response_id if candle is not None else None
                    version.confirmations = None
                    changes.append(HistoricalChange(minute, "material_revision", previous, candle))
                    continue
                # Strategies consume only OHLC. Volume changes are immaterial
                # when they leave both OHLC and traded-minute eligibility intact.
                changes.append(HistoricalChange(minute, "volume_revision", previous, candle))
            if candle is not None and version.stabilized_at is None:
                if version.confirmation_started:
                    version.state, version.stabilized_at = "stabilized", available_at
                    if response_id is not None:
                        version.confirmations = (version.first_response, response_id)
                    changes.append(HistoricalChange(minute, "stabilized", previous, candle))
                else:
                    version.first_response = response_id
                version.confirmation_started = True
        return changes

    def break_confirmation(self):
        for version in self.versions.values():
            if version.stabilized_at is None:
                version.confirmation_started = False
                version.first_response = None

    def stable_trade(self, minute):
        version = self.versions.get(minute)
        return version is not None and version.stabilized_at is not None and traded(version.candle)

    def ending_at(self, target):
        bars = []
        while self.stable_trade(target):
            bars.append((target, self.versions[target].candle.prices))
            target -= daily.MINUTE
        return bars[::-1]

    def first_evaluation(self, target, bars):
        if target != self.evaluation_minute:
            self.evaluation_minute = target
            self.evaluations.clear()
        snapshot = tuple(bars)
        if snapshot in self.evaluations:
            return False
        self.evaluations.add(snapshot)
        return True


def evaluate(plan, cutoff, bars):
    """Evaluate the frozen strategy against a consecutive, completed prefix."""
    stamps = [stamp for stamp, _ in bars]
    i = len(stamps) - 1
    cutoff_index = (cutoff - stamps[0]) // daily.MINUTE
    try:
        rule = compare.strategy_rule(plan["strategy"], stamps, cutoff_index, plan["session"],
                                     total_bars=cutoff_index + 1)
    except daily.BacktestError:
        return "unavailable", None
    if i < rule.first_signal:
        return "warming", None
    level = daily.signal_at(rule, [prices for _, prices in bars], i, cutoff_index)
    if level is None:
        return "no_signal", None
    return "signal", daily.signal_fields(rule, stamps[i], bars[i][1][3], level)


class Coverage:
    """Summarize sampled WebSocket receipts and rejects per closed IST minute."""

    def __init__(self, start, now):
        self.minute = max(start, minute_of(now))
        self.started_at = now
        self.counts = Counter()
        self.freshness_counts = Counter()
        self.duplicate_freshness = Counter()
        self.prices = None

    def record(self, outcome, tick=None, *, freshness=None):
        self.counts[outcome] += 1
        if freshness is not None:
            self.freshness_counts[freshness] += 1
            if outcome == "duplicate":
                self.duplicate_freshness[freshness] += 1
        if outcome == "accepted":
            price = tick.price
            if self.prices is None:
                self.prices = [price] * 4
            else:
                self.prices[1:] = max(self.prices[1], price), min(self.prices[2], price), price

    def closed(self, now, cutoff):
        while self.minute < min(minute_of(now), cutoff):
            counts, prices = dict(self.counts), self.prices
            yield {"minute": self.minute.isoformat(), "counts": counts, "partial_minute": self.minute < self.started_at,
                   "freshness_counts": dict(self.freshness_counts),
                   "duplicate_freshness": dict(self.duplicate_freshness),
                   "missing_observations": not (counts.keys() - {"reset"}), "missing_usable_trade": prices is None,
                   "sampled_prices": list(map(str, prices)) if prices else None}
            self.minute += daily.MINUTE
            self.counts.clear()
            self.freshness_counts.clear()
            self.duplicate_freshness.clear()
            self.prices = None
