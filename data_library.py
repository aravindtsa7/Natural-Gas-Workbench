"""Read-only coverage and backtest checks for saved NATGASMINI option sessions."""

import re
from decimal import Decimal

import dhan_chart
import research_backtest as research


SETTING_FIELDS = {"lookback", "cutoff", "round_trip_fee", "slippage_per_fill"}


def validate_filters(values):
    if not isinstance(values, dict) or not set(values) <= dhan_chart.CONTRACT_FIELDS:
        raise research.BacktestError("Filter by expiry, strike, side or exact Dhan security ID.")
    if any(not isinstance(value, str) for value in values.values()):
        raise research.BacktestError("Enter each contract filter as text.")
    filters = {field: value for field, value in values.items() if value}
    if "expiry" in filters:
        dhan_chart.iso_date(filters["expiry"])
    if "strike" in filters:
        strike = filters["strike"]
        if not re.fullmatch(r"[0-9]{1,9}(?:\.[0-9]{1,6})?", strike) or Decimal(strike) <= 0:
            raise research.BacktestError("Enter a positive option strike with up to six decimals.")
        filters["strike"] = format(Decimal(strike).normalize(), "f")
    if filters.get("side", "CE") not in ("CE", "PE"):
        raise research.BacktestError("Choose CE or PE for the option side.")
    if "security_id" in filters and not re.fullmatch(r"[1-9][0-9]{0,11}", filters["security_id"]):
        raise research.BacktestError("Enter the full numeric Dhan security ID.")
    return filters


def eligibility(store, session, settings):
    if session["coverage"] is None:
        return {"status": "ineligible", "reason": "Saved candle count or timestamps are inconsistent."}
    if settings is None:
        return {"status": "unchecked"}
    try:
        metadata, rows = research.read_snapshot(store, session["id"])
        research.calculate(metadata, rows, research.day_settings(settings, session["session"]))
    except research.BacktestError as exc:
        return {"status": "ineligible", "reason": str(exc)}
    return {"status": "eligible"}


def view(store, request):
    if not set(request) <= {"filters", "settings"}:
        raise research.BacktestError("Use contract filters and the current backtest settings.")
    filters = validate_filters(request.get("filters", {}))
    settings = None
    if "settings" in request:
        raw = request["settings"]
        if not isinstance(raw, dict) or set(raw) != SETTING_FIELDS:
            raise research.BacktestError("Enter the lookback, cutoff, fee and slippage for an eligibility check.")
        settings = research.strategy_settings(raw)
    coverage = dhan_chart.saved_coverage(store)
    sessions = [{**session, "source": dhan_chart.SOURCE, "interval_minutes": 1,
                 "eligibility": eligibility(store, session, settings)}
                for session in coverage["sessions"]
                if all(session["contract"][field] == value for field, value in filters.items())]
    return {"sessions": sessions, "settings": settings, "expired_archive_available": False}
