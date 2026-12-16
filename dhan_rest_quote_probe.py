"""Run one read-only quote request, or pass --self-test for offline fixtures."""

import getpass
import io
import json
import re
import sys
import warnings

import dhan_rest_quote as rest


SECURITY_ID = "586795"


def metadata(reply):
    quote = reply.quote
    return {"http_status": reply.http_status, "response_status": reply.response_status, "error_code": reply.error_code,
            "last_price_present": bool(quote and quote.last_price is not None), "ohlc_present": bool(quote and quote.ohlc_present),
            "top_bid_present": bool(quote and quote.bid is not None), "top_ask_present": bool(quote and quote.ask is not None),
            "bid_ask_spread_price_units": quote.spread if quote else None}


def self_test():
    from unittest.mock import patch

    class Response(io.BytesIO):
        code = 200
        headers = {}

    payload = {"status": "success", "data": {"MCX_COMM": {SECURITY_ID: {"last_price": 105.25,
               "last_trade_time": "15/12/2026 09:00:01", "ohlc": {"open": 104, "high": 107, "low": 103, "close": 105},
               "depth": {"buy": [{"price": 105.2}], "sell": [{"price": 105.4}]}}}}}
    with patch.object(rest, "build_opener") as build:
        opener = build.return_value.open
        opener.return_value = Response(json.dumps(payload).encode())
        result = metadata(rest.fetch_quote(SECURITY_ID, "fixture-client", "fixture-token"))
        request, = opener.call_args.args
        assert request.get_method() == "POST" and request.full_url == rest.URL
        assert json.loads(request.data) == {"MCX_COMM": [586795]}
        assert result == {"http_status": 200, "response_status": "success", "error_code": None,
                          "last_price_present": True, "ohlc_present": True, "top_bid_present": True,
                          "top_ask_present": True, "bid_ask_spread_price_units": "0.2"}
    return result


def main():
    if sys.argv[1:] == ["--self-test"]:
        try:
            print(json.dumps(self_test()))
        except Exception:
            print("Offline quote self-test failed.", file=sys.stderr)
            return 1
        return 0
    if sys.argv[1:] or not sys.stdin.isatty():
        print("Run in an interactive terminal or pass --self-test.", file=sys.stderr)
        return 1
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            client_id = getpass.getpass("Dhan Client ID (hidden): ")
            token = getpass.getpass("Dhan Access Token (hidden): ")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", client_id) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,4096}", token):
            print("Credential input format was rejected.", file=sys.stderr)
            return 1
        reply = rest.fetch_quote(SECURITY_ID, client_id, token)
    except (Exception, KeyboardInterrupt):
        reply = rest.Reply()
    print(json.dumps(metadata(reply)))
    return 0 if reply.quote is not None else 1


if __name__ == "__main__":
    sys.exit(main())
