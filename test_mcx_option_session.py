import csv
import datetime as dt
import getpass
import io
import json
import tempfile
import unittest
import warnings
from contextlib import redirect_stderr, redirect_stdout
from decimal import Decimal, localcontext
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import mcx_option_session as tool


MASTER_HEADER = "EXCH_ID,SEGMENT,SECURITY_ID,INSTRUMENT,UNDERLYING_SYMBOL,SYMBOL_NAME,SM_EXPIRY_DATE,STRIKE_PRICE,OPTION_TYPE\n"
MASTER_ROW = "MCX,M,586795,OPTFUT,NATGASMINI,NATGASMINI,2026-12-23,375.00000,CE\n"
BHAV_HEADER = "Date,Instrument Name,Symbol,Expiry Date,Option Type,Strike Price,Open,High,Low,Close,Settlement Price,Volume(Lots)\n"
BHAV_ROW = "11 Dec 2026,OPTFUT,NATGASMINI,23DEC2026,CE,375.00,24.15,28.20,18.25,23.55,88.00,10\n"
MOCK_TOKEN = "mock-token-for-test"


def candle_payload(raw_volume=(6, 4)):
    # Intentionally unsorted. 03:30 UTC is 09:00 IST.
    start = int(dt.datetime(2026, 12, 11, 3, 30, tzinfo=dt.timezone.utc).timestamp())
    return {"timestamp": [start + 120, start], "open": [24, Decimal("24.15")],
            "high": [Decimal("28.20"), 25], "low": [Decimal("18.25"), 22],
            "close": [Decimal("23.55"), 24], "volume": list(raw_volume)}


class DhanRequestTests(unittest.TestCase):
    @patch.object(tool, "build_opener")
    def test_posts_only_the_documented_intraday_request(self, build):
        wire = json.dumps(candle_payload(), default=float).encode()
        response = io.BytesIO(wire)
        response.status = 200
        build.return_value.open.return_value = response
        result = tool.fetch_intraday("586795", MOCK_TOKEN)
        request = build.return_value.open.call_args.args[0]
        self.assertIsInstance(build.call_args.args[0], tool.NoRedirect)
        self.assertEqual(request.full_url, "https://api.dhan.co/v2/charts/intraday")
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(request.get_header("Access-token"), MOCK_TOKEN)
        self.assertEqual(request.get_header("Content-type"), "application/json")
        self.assertEqual(json.loads(request.data), {
            "securityId": "586795", "exchangeSegment": "MCX_COMM", "instrument": "OPTFUT",
            "interval": "1", "oi": "false", "fromDate": "2026-12-11", "toDate": "2026-12-12",
        })
        self.assertEqual(result["open"][1], Decimal("24.15"))
        build.return_value.open.assert_called_once()

    @patch.object(tool, "build_opener")
    def test_sanitizes_http_errors_and_refuses_redirects(self, build):
        for code in (302, 401):
            with self.subTest(code=code):
                build.return_value.open.side_effect = HTTPError(
                    tool.INTRADAY_URL, code, MOCK_TOKEN, None, io.BytesIO(MOCK_TOKEN.encode()))
                with self.assertRaisesRegex(tool.SessionError, f"HTTP {code}") as result:
                    tool.fetch_intraday("586795", MOCK_TOKEN)
                self.assertNotIn(MOCK_TOKEN, str(result.exception))
        self.assertIsNone(tool.NoRedirect().redirect_request(None, None, 302, "", {}, "https://example.org"))

    @patch.object(tool, "read_dhan")
    def test_rejects_malformed_or_duplicate_json_fields(self, read):
        for raw, error in ((b"garbage", "valid JSON"),
                           (b'{"securityId":"1","securityId":"586795"}', "duplicate field")):
            with self.subTest(raw=raw):
                read.return_value = raw
                with self.assertRaisesRegex(tool.SessionError, error):
                    tool.fetch_intraday("586795", MOCK_TOKEN)

    @patch.object(tool, "build_opener")
    def test_diagnostics_are_opt_in_and_limit_output_to_safe_response_details(self, build):
        payload = json.dumps({
            "timestamp": [1796959800.0, "1796959860", {"echo": MOCK_TOKEN}, 1796959980],
            "volume": [6.25, MOCK_TOKEN, 0, 1234567],
            "open": ["unsampled-prices"], "errorMessage": "unsampled-error-text", MOCK_TOKEN: "secret",
        }).encode()
        for enabled in (False, True):
            with self.subTest(enabled=enabled):
                response = io.BytesIO(payload)
                response.status = 200
                build.return_value.open.return_value = response
                console = io.StringIO()
                with redirect_stderr(console), redirect_stdout(console):
                    tool.fetch_intraday("586795", MOCK_TOKEN, diagnostics=enabled)
                if enabled:
                    self.assertEqual(console.getvalue().splitlines(), [
                        "Diagnostic HTTP status: 200",
                        "Diagnostic response fields: [timestamp, volume, open, errorMessage, <omitted>]",
                        "Diagnostic timestamp element types: [Decimal, dict, int, str]",
                        "Diagnostic raw timestamp sample: [1796959800.0, '1796959860', <omitted>]",
                        "Diagnostic volume element types: [Decimal, int, str]",
                        "Diagnostic raw volume sample: [6.25, <omitted>, 0]",
                    ])
                else:
                    self.assertEqual(console.getvalue(), "")

    def test_diagnostics_omit_token_echoes_and_keep_timestamp_shaped_text(self):
        console = io.StringIO()
        with redirect_stderr(console):
            tool.report_diagnostics({
                "timestamp": [MOCK_TOKEN, "2026-12-11T09:00:00+05:30", "unexpected reply text"],
            }, MOCK_TOKEN)
        self.assertIn("[<omitted>, '2026-12-11T09:00:00+05:30', <omitted>]", console.getvalue())
        self.assertNotIn(MOCK_TOKEN, console.getvalue())

    @patch.object(tool.sys, "stdin", Mock())
    @patch.object(tool.getpass, "getpass")
    def test_token_requires_hidden_interactive_input(self, prompt):
        tool.sys.stdin.isatty.return_value = False
        with self.assertRaisesRegex(tool.SessionError, "interactive terminal"):
            tool.prompt_token()
        prompt.assert_not_called()
        tool.sys.stdin.isatty.return_value = True
        prompt.side_effect = lambda _: warnings.warn("echo unsupported", getpass.GetPassWarning)
        with self.assertRaisesRegex(tool.SessionError, "Hidden token entry"):
            tool.prompt_token()


class ValidationTests(unittest.TestCase):
    def test_requires_unique_current_master_contract_and_security_id(self):
        distractor = MASTER_ROW.replace("586795", "12345").replace("CE", "PE")
        self.assertEqual(tool.resolve_security_id(io.StringIO(MASTER_HEADER + distractor + MASTER_ROW)), "586795")
        for bad in ("", MASTER_ROW.replace("586795", "12345"), MASTER_ROW * 2,
                    MASTER_ROW + MASTER_ROW.replace("586795", "12345"),
                    MASTER_ROW.replace("NATGASMINI", "NATURALGAS"),
                    MASTER_ROW.replace("23,375", "24,375"),
                    MASTER_ROW + distractor.replace("12345", "586795")):
            with self.subTest(bad=bad), self.assertRaisesRegex(tool.SessionError, "uniquely confirm"):
                tool.resolve_security_id(io.StringIO(MASTER_HEADER + bad))

    def test_refuses_open_session_or_expired_instrument(self):
        for bad in (tool.SESSION_OPEN, dt.datetime.combine(tool.EXPIRY, dt.time(23, 55), tool.IST)):
            with self.subTest(bad=bad), self.assertRaisesRegex(tool.SessionError, "still-active"):
                tool.check_sample_window(bad)
        tool.check_sample_window(tool.SESSION_CLOSE)

    def test_timestamps_are_sorted_ist_and_report_grid_gaps_without_filling(self):
        candles = tool.normalize_intraday(candle_payload())
        self.assertEqual([b.timestamp.isoformat() for b in candles], [
            "2026-12-11T09:00:00+05:30", "2026-12-11T09:02:00+05:30"])
        gaps = tool.missing_ranges(candles)
        self.assertEqual([(a.strftime("%H:%M"), b.strftime("%H:%M")) for a, b in gaps],
                         [("09:01", "09:01"), ("09:03", "23:54")])
        self.assertEqual(tool.missing_ranges(candles[1:])[0],
                         (tool.SESSION_OPEN, tool.SESSION_OPEN + tool.MINUTE))

    @patch.object(tool, "read_dhan")
    def test_normalizes_whole_seconds_from_wire_without_rounding(self, read):
        start = int(tool.SESSION_OPEN.timestamp())
        payload = candle_payload()
        wire_json = json.dumps(payload, default=float)
        timestamp_array = json.dumps(payload["timestamp"])
        for representation in (f"[{start + 120}.0000, {start}.0]",
                               f'["{start + 120}", "{start}.0000"]',
                               f'[{(start + 120) * 100}e-2, "{start * 100}e-2"]'):
            with self.subTest(representation=representation):
                read.return_value = wire_json.replace(timestamp_array, representation, 1).encode()
                candles = tool.normalize_intraday(tool.fetch_intraday("586795", MOCK_TOKEN))
                self.assertEqual([c.timestamp.isoformat() for c in candles], [
                    "2026-12-11T09:00:00+05:30", "2026-12-11T09:02:00+05:30"])

        # A binary float would round away this fractional second at the session's epoch magnitude.
        read.return_value = wire_json.replace(timestamp_array, f"[{start + 120}, {start}.0000000001]", 1).encode()
        with self.assertRaisesRegex(tool.SessionError, "whole Unix seconds"):
            tool.normalize_intraday(tool.fetch_intraday("586795", MOCK_TOKEN))

    def test_rejects_duplicate_outside_date_and_unaligned_timestamps(self):
        payload = candle_payload()
        start = payload["timestamp"][1]
        next_ist_day = int(dt.datetime(2026, 12, 11, 18, 30, tzinfo=dt.timezone.utc).timestamp())
        close = int(tool.SESSION_CLOSE.timestamp())
        for bad, error in ((start, "Duplicate"), (f"{start}.00", "Duplicate"),
                           (Decimal(f"{start}.0"), "Duplicate"), (next_ist_day, "outside the requested IST date"),
                           (str(next_ist_day), "outside the requested IST date"),
                           (str(start + 1), "minute grid"), (close, "minute grid"),
                           (start * 1000, "Unix seconds range"), (str(start * 1000), "Unix seconds range"),
                           (Decimal(f"{start * 1000}.0"), "Unix seconds range"),
                           ("1e1000000000", "Unix seconds range")):
            with self.subTest(bad=bad), self.assertRaisesRegex(tool.SessionError, error):
                tool.normalize_intraday(dict(payload, timestamp=[start, bad]))

    def test_rejects_ambiguous_and_fractional_timestamp_values(self):
        start = int(tool.SESSION_OPEN.timestamp())
        for value in (True, None, [], {}, Decimal("NaN"), Decimal("Infinity"), Decimal(f"{start}.5"),
                      f"{start}.0000000001", f"0{start}", f" {start}", f"+{start}",
                      f"{start}_0", "2026-12-11T09:00:00+05:30"):
            with self.subTest(value=value), self.assertRaisesRegex(tool.SessionError, "whole Unix seconds"):
                tool.parse_unix_seconds(value)

    def test_rejects_api_error_wrong_contract_and_invalid_candles(self):
        payload = candle_payload()
        for change, error in (({"errorCode": "DH-905", "errorMessage": MOCK_TOKEN}, "returned an error"),
                              ({"status": "failure"}, "unsuccessful status"),
                              ({"securityId": "12345"}, "mismatched contract"),
                              ({"optionType": "PE"}, "mismatched contract"),
                              ({"strikePrice": 380}, "mismatched contract"),
                              ({"expiryDate": "2027-01-21"}, "mismatched contract"),
                              ({"open": []}, "equally sized"),
                              ({"open": [True, 24]}, "finite non-negative"),
                              ({"low": [26, 22]}, "Inconsistent OHLC")):
            with self.subTest(change=change):
                with self.assertRaisesRegex(tool.SessionError, error) as result:
                    tool.normalize_intraday(payload | change)
                self.assertNotIn(MOCK_TOKEN, str(result.exception))
        matching = dict(payload, securityId=586795, optionType="CE", strikePrice="375.00000")
        self.assertEqual(len(tool.normalize_intraday(matching)), 2)

    def test_empty_candles_report_all_minutes_absent(self):
        empty = {key: [] for key in candle_payload()}
        candles = tool.normalize_intraday(empty)
        output = io.StringIO()
        with redirect_stdout(output):
            tool.report(candles, tool.read_bhavcopy(io.StringIO(BHAV_HEADER + BHAV_ROW)))
        self.assertIn("Absent minutes: 895", output.getvalue())
        self.assertIn("UNVERIFIED", output.getvalue())

    def test_requires_exactly_one_traded_bhavcopy_row(self):
        for data, error in (("", "No exact"), (BHAV_ROW * 2, "Duplicate contract"),
                            (BHAV_ROW.replace(",CE,", ",PE,"), "No exact"),
                            (BHAV_ROW.replace("23DEC2026", "22DEC2026"), "No exact"),
                            (BHAV_ROW.replace("11 Dec", "10 Dec"), "must cover only"),
                            (BHAV_ROW.replace(",10\n", ",0\n"), "positive Volume"),
                            (BHAV_ROW.replace(",23.55,", ",,"), "Invalid price")):
            with self.subTest(data=data), self.assertRaisesRegex(ValueError, error):
                tool.read_bhavcopy(io.StringIO(BHAV_HEADER + data))
        other = BHAV_ROW.replace("NATGASMINI", "NATURALGAS")
        day = tool.read_bhavcopy(io.StringIO(BHAV_HEADER + other + BHAV_ROW))
        self.assertEqual(day.prices[-1], Decimal("23.55"))

    @patch.object(tool, "read_dhan")
    def test_whole_fractional_and_zero_volumes_preserve_exact_wire_digits(self, read):
        wire = json.dumps(candle_payload(), default=float)
        for first, second in (("9007199254740993.000", "0.0000000000000000000000000001"),
                              ("0.000", "0")):
            with self.subTest(first=first, second=second):
                read.return_value = wire.replace('"volume": [6, 4]', f'"volume": [{first}, {second}]').encode()
                candles = tool.normalize_intraday(tool.fetch_intraday("586795", MOCK_TOKEN))
                self.assertEqual([c.raw_volume.as_tuple() for c in candles],
                                 [Decimal(second).as_tuple(), Decimal(first).as_tuple()])
        self.assertEqual(tool.sum_raw_volume(candles), Decimal(0))

    def test_rejects_negative_nonfinite_and_invalid_raw_volume(self):
        for value in (-1, Decimal("-0.00000001"), Decimal("NaN"), Decimal("sNaN"),
                      Decimal("Infinity"), Decimal("-Infinity"), float("nan"), "1.25", True, None, []):
            with self.subTest(value=value), self.assertRaisesRegex(tool.SessionError, "volume must be a finite non-negative number"):
                tool.normalize_intraday(candle_payload((value, 0)))

    def test_raw_volume_total_is_lossless_under_low_decimal_precision(self):
        large = Decimal("123456789012345678901234567890.0000000000000000000000000000")
        tiny = Decimal("0.0000000000000000000000000001")
        expected = Decimal("123456789012345678901234567890.0000000000000000000000000001")
        candles = tool.normalize_intraday(candle_payload((large, tiny)))
        with localcontext() as context:
            context.prec = 4
            self.assertEqual(tool.sum_raw_volume(candles), expected)
            self.assertEqual(context.prec, 4)

    def test_reconciliation_reports_exact_matches_mismatches_and_unknown_volume(self):
        bhavcopy = tool.read_bhavcopy(io.StringIO(BHAV_HEADER + BHAV_ROW))
        for close, status in ((Decimal("23.55"), "MATCH"), (Decimal("23.50"), "MISMATCH")):
            for volumes, raw_total in (((Decimal("6.2500"), Decimal("3.7500")), "10.0000"),
                                       ((Decimal("1499.75"), Decimal("1000.25")), "2500.00")):
                with self.subTest(close=close, volumes=volumes):
                    output = io.StringIO()
                    payload = dict(candle_payload(volumes), close=[close, 24])
                    with redirect_stdout(output):
                        tool.report(tool.normalize_intraday(payload), bhavcopy)
                    self.assertIn(f"OHLC comparison: {status}", output.getvalue())
                    self.assertIn(f"Volume comparison: UNVERIFIED | Dhan raw total {raw_total} (unit unknown) | MCX 10 lots",
                                  output.getvalue())
                    self.assertIn("UNVERIFIED | The Dhan volume unit", output.getvalue())
                    self.assertIn("Absent minutes: 893", output.getvalue())
                    if status == "MISMATCH":
                        self.assertIn("difference -0.050000", output.getvalue())


class ExportTests(unittest.TestCase):
    @patch.object(tool.csv, "writer")
    def test_failed_write_removes_the_new_incomplete_csv(self, writer):
        writer.return_value.writerow.side_effect = OSError("Disk full")
        with tempfile.TemporaryDirectory() as scratch:
            output = Path(scratch) / "sample.csv"
            with self.assertRaises(OSError):
                tool.write_csv(output, tool.normalize_intraday(candle_payload()))
            self.assertFalse(output.exists())

    @patch.object(tool, "check_sample_window")
    @patch.object(tool, "prompt_token", return_value=MOCK_TOKEN)
    @patch.object(tool, "build_opener")
    def test_full_cli_exports_only_normalized_rows_and_leaves_unknown_lots_blank(self, build, prompt, _):
        for mode in ("valid", "invalid_volume", "api_error"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as scratch:
                success = mode == "valid"
                bhavcopy = Path(scratch) / "bhavcopy.csv"
                output = Path(scratch) / "sample.csv"
                bhavcopy.write_text(BHAV_HEADER + BHAV_ROW, encoding="utf-8-sig")
                args = ["--bhavcopy", str(bhavcopy), "--output", str(output), "--diagnostics"]
                if mode == "api_error":
                    payload = {"errorCode": "DH-905", "errorMessage": MOCK_TOKEN}
                else:
                    payload = candle_payload((Decimal("6.2501") if success else Decimal("-0.125"),
                                              Decimal("3.7499")))
                response = io.BytesIO(json.dumps(payload, default=float).encode())
                response.status = 200
                master = io.BytesIO((MASTER_HEADER + MASTER_ROW).encode())
                master.status = 206
                build.return_value.open.reset_mock()
                build.return_value.open.side_effect = [master, response]
                console = io.StringIO()
                with redirect_stdout(console), redirect_stderr(console):
                    self.assertEqual(tool.main(args), 2 if success else 1)
                self.assertIn("UNVERIFIED", console.getvalue())
                self.assertNotIn(MOCK_TOKEN, console.getvalue())
                self.assertEqual(console.getvalue().count("Diagnostic HTTP status:"), 1)
                self.assertIn("Diagnostic HTTP status: 200", console.getvalue())
                calls = build.return_value.open.call_args_list
                self.assertEqual(len(calls), 2)
                self.assertEqual(calls[0].args[0].full_url, tool.MASTER_URL)
                self.assertIsNone(calls[0].args[0].get_header("Access-token"))
                self.assertEqual(calls[1].args[0].full_url, tool.INTRADAY_URL)
                self.assertEqual(output.exists(), success)
                if mode == "invalid_volume":
                    logged = console.getvalue()
                    self.assertLess(logged.index("Diagnostic raw volume sample: [-0.125, 3.7499]"),
                                    logged.index("Dhan candle volume must be a finite non-negative number"))
                if success:
                    with output.open(encoding="utf-8", newline="") as file:
                        rows = list(csv.reader(file))
                    self.assertEqual(rows[0], list(tool.CSV_COLUMNS))
                    self.assertEqual(len(rows), 3)
                    self.assertEqual(rows[1], ["2026-12-11T09:00:00+05:30", "NATGASMINI", "OPTFUT",
                                               "2026-12-23", "CE", "375", "24.15", "25", "22", "24", "3.7499", ""])
                    self.assertEqual(rows[2][-2:], ["6.2501", ""])
                    with redirect_stderr(io.StringIO()):
                        self.assertEqual(tool.main(args), 1)
                    self.assertEqual(output.read_text(encoding="utf-8").count("+05:30"), 2)
        self.assertEqual(prompt.call_count, 3)


if __name__ == "__main__":
    unittest.main()
