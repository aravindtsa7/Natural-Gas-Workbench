import base64
import datetime as dt
import io
import json
import multiprocessing as mp
import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

import dhan_auth as auth
import mcx_option_session as historical


CLIENT = "auth-fixture-client"
PIN = "001234"
SECRET = "JBSWY3DPEHPK3PXP"
SEED = "auth-fixture-bootstrap"
REPLACEMENT = "auth-fixture-replacement"
REAL_AUTH_REQUEST = auth.auth_request


def jwt(expiry):
    payload = base64.urlsafe_b64encode(json.dumps({"exp": expiry}).encode()).decode().rstrip("=")
    return f"fixture.{payload}.signature"


def issued(token=REPLACEMENT):
    expiration = dt.datetime.now(auth.IST) + dt.timedelta(hours=24)
    return {"accessToken": token, "expiryTime": expiration.replace(tzinfo=None).isoformat(), "dhanClientId": CLIENT}


def acquire_in_child(directory, ready, log, fail):
    manager = auth.DhanAuth(CLIENT, pin=PIN, secret=SECRET, directory=directory)

    def issue(_):
        log.put(("mint", os.getpid()))
        time.sleep(.25)
        if fail:
            raise auth.AuthError("Mock provider rejected issuance.")
        return issued()

    with patch.object(auth, "auth_request", side_effect=issue), patch.object(auth.pyotp.TOTP, "now", return_value="000123"):
        if not ready.wait(10):
            raise RuntimeError("Parent did not release the workers")
        try:
            log.put(("token", manager.get().token))
        except auth.AuthError:
            log.put(("failed", None))


class DhanAuthTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.directory = Path(scratch.name) / "private"
        self.cache = self.directory / "dhan-token.json"
        self.transport = self.enterContext(patch.object(auth, "auth_request", side_effect=AssertionError("Unexpected auth HTTP")))

    def manager(self, token="", *, generate=True):
        return auth.DhanAuth(CLIENT, token, PIN if generate else "", SECRET if generate else "", directory=self.directory)

    def test_environment_precedence_and_timing_guard_without_writing_dotenv(self):
        env_file = self.directory.parent / ".env"
        configuration = f"DHAN_CLIENT_ID=file-fixture\nDHAN_PIN={PIN}\nDHAN_TOTP_SECRET={SECRET}\n"
        env_file.write_text(configuration, encoding="utf-8")
        self.transport.side_effect = lambda _: issued()
        with patch.dict(os.environ, {"DHAN_CLIENT_ID": CLIENT, "DHAN_AUTH_CACHE_DIR": str(self.directory)}, clear=True):
            manager = auth.DhanAuth.from_env(env_file)
        self.assertEqual(manager.status(), {"state": "configured", "client_id": "********"})
        self.assertFalse(self.directory.exists())
        self.transport.assert_not_called()
        near_rollover = int(time.time() // 30) * 30 + 29
        with patch.object(auth.time, "time", return_value=near_rollover), patch.object(auth.time, "sleep") as pause, \
             patch.object(auth.pyotp.TOTP, "now", return_value="000123"):
            self.assertEqual(manager.get().token, REPLACEMENT)
        pause.assert_called_once_with(1.2)
        request, = self.transport.call_args.args
        parsed = urlsplit(request.full_url)
        self.assertEqual(request.method, "POST")
        self.assertEqual((parsed.scheme, parsed.netloc, parsed.path), ("https", "auth.dhan.co", "/app/generateAccessToken"))
        self.assertEqual(parse_qs(parsed.query), {"dhanClientId": [CLIENT], "pin": [PIN], "totp": ["000123"]})
        self.assertEqual(env_file.read_text(encoding="utf-8"), configuration)
        cache_text = self.cache.read_text(encoding="utf-8")
        for restricted in (CLIENT, PIN, SECRET, "000123"):
            self.assertNotIn(restricted, cache_text)
        if os.name != "nt":
            self.assertEqual(self.directory.stat().st_mode & 0o777, 0o700)
            self.assertEqual(self.cache.stat().st_mode & 0o777, 0o600)

    def test_renews_active_web_token_near_expiry_and_shares_it_after_restart(self):
        token = jwt(int(time.time()) + 30)
        self.transport.side_effect = None
        self.transport.return_value = issued()
        manager = self.manager(token, generate=False)
        self.assertEqual(manager.get().token, REPLACEMENT)
        request, = self.transport.call_args.args
        self.assertEqual((request.get_method(), request.full_url), ("GET", auth.RENEW))
        self.assertEqual(request.get_header("Access-token"), token)
        self.assertEqual(request.get_header("Dhanclientid"), CLIENT)
        self.assertEqual(self.manager(token, generate=False).get().token, REPLACEMENT)
        self.assertEqual(self.manager(SEED, generate=False).get().token, SEED)
        self.transport.assert_called_once()

    def test_expired_web_token_fails_closed_and_expired_seed_with_totp_is_replaced(self):
        token = jwt(int(time.time()) - 1)
        with self.assertRaisesRegex(auth.AuthError, "expired or was rejected"):
            self.manager(token, generate=False).get()
        self.transport.assert_not_called()
        self.transport.side_effect = None
        self.transport.return_value = issued()
        with patch.object(auth.pyotp.TOTP, "now", return_value="000123"):
            self.assertEqual(self.manager(token).get().token, REPLACEMENT)
        self.assertTrue(self.transport.call_args.args[0].full_url.startswith(auth.GENERATE + "?"))

    def test_failed_proactive_renewal_keeps_active_token_until_expiry(self):
        now = int(time.time())
        seed = jwt(now + 20)
        self.transport.side_effect = auth.AuthError("Sanitized auth request failure.")
        manager = self.manager(seed, generate=False)
        with patch.object(auth.time, "time", return_value=now):
            self.assertEqual(manager.get().token, seed)
        with patch.object(auth.time, "time", return_value=now + 19):
            self.assertEqual(manager.get().token, seed)
        with patch.object(auth.time, "time", return_value=now + 21):
            with self.assertRaises(auth.AuthError):
                manager.get()
        self.transport.assert_called_once()

    def test_rejection_reuses_peers_token_and_repeated_failure_enters_cooldown(self):
        self.transport.side_effect = None
        self.transport.return_value = issued()
        first, second = self.manager(SEED), self.manager(SEED)
        old = first.get()
        with patch.object(auth.pyotp.TOTP, "now", return_value="000123"):
            new = first.get(rejected=old)
        self.assertEqual(new.token, REPLACEMENT)
        self.assertEqual(second.get(rejected=old), new)
        second.reject(old)
        self.assertEqual(second.get(), new)
        second.verified(new)
        self.assertEqual(second.status(), {"state": "connected", "client_id": "********"})
        first.reject(new)
        with self.assertRaisesRegex(auth.AuthError, "cooling down"):
            second.get()
        self.assertEqual(second.status(), {"state": "unavailable", "client_id": "********"})
        self.assertNotIn(REPLACEMENT, repr(new))
        self.transport.assert_called_once()

    def test_bad_reply_does_not_replace_token_or_include_provider_details(self):
        for reply in ({"accessToken": REPLACEMENT, "expiryTime": "bad", "detail": SEED},
                      {**issued(), "dhanClientId": "wrong-fixture"},
                      {**issued(), "accessToken": jwt(int(time.time()) - 10)}):
            with self.subTest(fields=list(reply)):
                self.cache.unlink(missing_ok=True)
                self.transport.side_effect = None
                self.transport.return_value = reply
                manager = self.manager(SEED)
                with patch.object(auth.pyotp.TOTP, "now", return_value="000123"), self.assertRaises(auth.AuthError) as error:
                    manager.get(rejected=manager.get())
                self.assertNotIn(REPLACEMENT, str(error.exception))
                self.assertNotIn(SEED, str(error.exception))
                self.assertEqual(manager.status()["state"], "unavailable")

    def test_historical_auth_error_envelope_retries_only_once_and_paces_both_requests(self):
        manager = self.manager(SEED)
        paced = []
        with patch.object(manager, "_issue", return_value=(REPLACEMENT, int(time.time()) + 3600)) as issue, \
             patch.object(historical, "fetch_intraday", return_value={"errorCode": "DH-901", "errorMessage": SEED}) as fetch:
            with self.assertRaisesRegex(auth.AuthError, "after one retry"):
                historical.authenticated_intraday(manager, "586795", before_fetch=lambda: paced.append(True))
        issue.assert_called_once()
        self.assertEqual(issue.call_args.args, (SEED,))
        self.assertEqual([call.args[1] for call in fetch.call_args_list], [SEED, REPLACEMENT])
        self.assertEqual(paced, [True, True])
        self.assertEqual(manager.status()["state"], "unavailable")

    def test_stop_during_historical_rejection_does_not_start_auth_retry(self):
        manager = self.manager(SEED)
        stopped = threading.Event()

        def rejected(*args, **kwargs):
            stopped.set()
            return {"errorCode": "DH-901"}

        with patch.object(historical, "fetch_intraday", side_effect=rejected) as fetch:
            with self.assertRaises(auth.AuthCancelled):
                historical.authenticated_intraday(manager, "586795", stopped=stopped)
        fetch.assert_called_once()
        self.transport.assert_not_called()
        self.assertFalse(self.cache.exists())
        self.assertEqual(manager.get().token, SEED)

    def test_stop_before_issuance_boundary_leaves_cache_and_cooldown_alone(self):
        manager = self.manager(SEED)
        stopped = threading.Event()

        def prepare(_):
            stopped.set()
            return "000123"

        with patch.object(auth.pyotp.TOTP, "now", autospec=True, side_effect=prepare):
            with self.assertRaises(auth.AuthCancelled):
                manager.get(rejected=manager.get(), stopped=stopped)
        self.transport.assert_not_called()
        self.assertFalse(self.cache.exists())
        self.assertEqual(manager.get().token, SEED)

    def test_stopped_issuer_publishes_in_flight_result_for_a_concurrent_consumer(self):
        manager = self.manager()
        peer = self.manager()
        stopped = threading.Event()
        abandoned = threading.Event()
        started = threading.Event()
        finish = threading.Event()

        def upstream(_):
            started.set()
            self.assertTrue(finish.wait(5))
            return issued()

        self.transport.side_effect = upstream
        with patch.object(auth.pyotp.TOTP, "now", return_value="000123"), ThreadPoolExecutor(max_workers=3) as workers:
            issuing = workers.submit(manager.get, stopped=stopped)
            try:
                self.assertTrue(started.wait(5))
                waiting = workers.submit(peer.get, stopped=abandoned)
                competing = workers.submit(peer.get)
                stopped.set()
                abandoned.set()
                with self.assertRaises(auth.AuthCancelled):
                    waiting.result(5)
            finally:
                finish.set()
            with self.assertRaises(auth.AuthCancelled):
                issuing.result(5)
            self.assertEqual(competing.result(5).token, REPLACEMENT)
        self.transport.assert_called_once()
        self.assertEqual(peer.get().token, REPLACEMENT)
        self.assertEqual(peer._state()["retry_at"], 0)

    def test_atomic_replace_failure_preserves_old_file_and_cleans_temporary_file(self):
        with auth.token_lock(self.directory):
            pass
        auth.write_state(self.cache, {"value": "original"})
        with patch.object(auth.os, "replace", side_effect=PermissionError("simulated failure")):
            with self.assertRaises(PermissionError):
                auth.write_state(self.cache, {"value": "new"})
        self.assertEqual(json.loads(self.cache.read_text(encoding="utf-8")), {"value": "original"})
        self.assertEqual(list(self.directory.glob("*.tmp")), [])

    @unittest.skipUnless(os.name == "nt", "Windows ACLs require NTFS")
    def test_windows_cache_acl_is_private_before_issuance_and_after_replacement(self):
        import dhan_windows_acl as acl

        old_expiry = int(time.time()) - 1
        manager = self.manager(jwt(old_expiry))
        original_replace = os.replace
        verified = []

        def replace(source, destination):
            acl.verify_private(Path(source))
            original_replace(source, destination)
            acl.verify_private(Path(destination))
            verified.append(destination)

        def issue(_, *, before_request, stopped):
            before_request()
            acl.verify_private(self.directory, directory=True)
            acl.verify_private(self.cache)
            return REPLACEMENT, int(time.time()) + 3600

        with patch.object(auth.os, "replace", side_effect=replace), patch.object(manager, "_issue", side_effect=issue):
            self.assertEqual(manager.get().token, REPLACEMENT)
        self.assertEqual(verified, [self.cache, self.cache])

    @unittest.skipUnless(os.name == "nt", "Windows ACLs require NTFS")
    def test_windows_refuses_to_issue_or_reuse_tokens_with_broad_access(self):
        import dhan_windows_acl as acl

        security = acl.security
        for target in (self.directory, self.cache):
            with self.subTest(directory=target == self.directory):
                with auth.token_lock(self.directory):
                    auth.write_state(self.cache, {"value": "synthetic content"})
                descriptor = security.GetNamedSecurityInfo(str(target), security.SE_FILE_OBJECT,
                                                           security.DACL_SECURITY_INFORMATION)
                dacl = descriptor.GetSecurityDescriptorDacl()
                dacl.AddAccessAllowedAce(security.ACL_REVISION, 1, security.ConvertStringSidToSid("S-1-1-0"))
                flags = security.DACL_SECURITY_INFORMATION | security.PROTECTED_DACL_SECURITY_INFORMATION
                security.SetNamedSecurityInfo(str(target), security.SE_FILE_OBJECT, flags, None, None, dacl, None)
                self.assertEqual(self.manager().status()["state"], "unavailable")
                with self.assertRaisesRegex(auth.AuthError, "private backend token storage"):
                    self.manager().get()
                # Reset the synthetic fixture between cases without changing other files.
                security.SetNamedSecurityInfo(str(target), security.SE_FILE_OBJECT, flags, None, None,
                                             descriptor.GetSecurityDescriptorDacl(), None)
        self.transport.assert_not_called()

    def test_direct_tls_errors_and_redirects_hide_urls_headers_and_bodies(self):
        private_url = f"{auth.GENERATE}?pin={PIN}&totp=000123"
        with patch.object(auth, "build_opener") as builder:
            builder.return_value.open.side_effect = HTTPError(private_url, 302, SECRET,
                                                              {"Location": "https://untrusted.invalid/"}, io.BytesIO(SEED.encode()))
            with self.assertRaises(auth.AuthError) as error:
                REAL_AUTH_REQUEST(auth.Request(private_url, method="POST"))
            proxy, redirects = builder.call_args.args
            self.assertEqual(proxy.proxies, {})
            self.assertIsNone(redirects.redirect_request(None, None, 302, "", {}, "https://untrusted.invalid/"))
            self.assertTrue(error.exception.__suppress_context__)
            for restricted in (private_url, PIN, SECRET, SEED):
                self.assertNotIn(restricted, str(error.exception))

    def test_multiple_processes_share_a_single_successful_or_failed_generation(self):
        context = mp.get_context("spawn")
        for fail in (False, True):
            with self.subTest(fail=fail):
                directory = self.directory.parent / f"workers-{fail}"
                ready, log = context.Event(), context.Queue()
                workers = [context.Process(target=acquire_in_child, args=(directory, ready, log, fail)) for _ in range(3)]
                for worker in workers:
                    worker.start()
                try:
                    ready.set()
                    records = [log.get(timeout=15) for _ in range(4)]
                    self.assertEqual(sum(kind == "mint" for kind, _ in records), 1)
                    expected = ("failed", None) if fail else ("token", REPLACEMENT)
                    self.assertEqual([record for record in records if record[0] != "mint"], [expected] * 3)
                    for worker in workers:
                        worker.join(5)
                        self.assertEqual(worker.exitcode, 0)
                finally:
                    for worker in workers:
                        if worker.is_alive():
                            worker.terminate()
                        worker.join()
                    log.close()
