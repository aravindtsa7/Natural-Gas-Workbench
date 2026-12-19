"""Server-only Dhan market-data credentials and a host-local token cache."""

import base64
import datetime as dt
import errno
import hashlib
import json
import os
import re
import stat
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

import pyotp
from dotenv import dotenv_values

if os.name == "nt":
    import dhan_windows_acl


ENV_FILE = Path(__file__).with_name(".env")
GENERATE = "https://auth.dhan.co/app/generateAccessToken"
RENEW = "https://api.dhan.co/v2/RenewToken"
CLIENT = re.compile(r"[A-Za-z0-9_-]{1,64}")
TOKEN = re.compile(r"[A-Za-z0-9_.-]{1,4096}")
AUTH_CODES = ("DH-901", "807", "808", "809", "810")
REFRESH_MARGIN = 120
COOLDOWN = 30
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
MAX_BODY = 16 * 1024


class AuthError(Exception):
    """Authentication failure with a credential-free message."""


class AuthCancelled(InterruptedError):
    """The run stopped before it could use authentication."""


def check_cancelled(stopped):
    if stopped is not None and stopped.is_set():
        raise AuthCancelled


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@dataclass(frozen=True, repr=False)
class Credentials:
    client_id: str
    token: str
    expires_at: int | None


def is_auth_rejection(status=None, code=None):
    return status == 401 or (type(code) in (str, int) and str(code) in AUTH_CODES)


def provider_auth_code(payload):
    if isinstance(payload, dict):
        for field in ("errorCode", "error_code"):
            code = payload.get(field)
            if is_auth_rejection(code=code):
                return str(code)
    return None


def valid_timestamp(value):
    return type(value) is int and 0 < value <= 253402300799


def token_expiry(token):
    # Dhan verifies the token. Its local JWT payload is used only for scheduling.
    try:
        _, payload, _ = token.split(".")
        value = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))["exp"]
        return value if valid_timestamp(value) else None
    except (KeyError, TypeError, ValueError, RecursionError):
        return None


def response_expiry(payload):
    try:
        stamp = dt.datetime.fromisoformat(payload.get("expiryTime"))
        return int((stamp if stamp.tzinfo else stamp.replace(tzinfo=IST)).timestamp())
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def auth_request(request):
    try:
        # The generation URL contains PIN and TOTP. Use direct TLS and never echo it.
        with build_opener(ProxyHandler({}), NoRedirect()).open(request, timeout=8) as response:
            if response.status != 200:
                raise AuthError("Dhan did not issue an access token.")
            raw = response.read(MAX_BODY + 1)
        if len(raw) > MAX_BODY:
            raise AuthError("Dhan returned an invalid authentication response.")
        return json.loads(raw)
    except HTTPError as exc:
        exc.close()
        raise AuthError("Dhan rejected the token request or is temporarily unavailable.") from None
    except (OSError, HTTPException, ValueError, RecursionError):
        raise AuthError("Dhan authentication could not be completed over HTTPS.") from None


def default_cache_directory():
    if os.name == "nt":
        return Path(os.environ.get("LOCALAPPDATA") or Path.home() / "AppData" / "Local") / "Natural-Gas-Workbench" / "dhan-auth"
    return Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local" / "state") / "natural-gas-workbench" / "dhan-auth"


def check_private(info, *, directory=False):
    expected_type = stat.S_ISDIR if directory else stat.S_ISREG
    if not expected_type(info.st_mode) or (os.name != "nt" and (info.st_uid != os.getuid() or info.st_mode & 0o077)):
        raise OSError("Dhan token state requires private, owner-only storage.")


def check_state_path(path, *, directory=False):
    if os.name == "nt":
        dhan_windows_acl.verify_private(path, directory=directory)
    else:
        check_private(path.lstat(), directory=directory)


@contextmanager
def token_lock(directory, *, stopped=None):
    # Adapted from dhan-bot's msvcrt/flock lock. The file stays in place between users.
    check_cancelled(stopped)
    if os.name == "nt":
        dhan_windows_acl.create_private_directory(directory)
    else:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        check_state_path(directory, directory=True)
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    lock_path = directory / "refresh.lock"
    if lock_path.is_symlink():
        raise OSError("Dhan token lock must be a regular file.")
    with os.fdopen(os.open(lock_path, flags, 0o600), "r+b") as stream:
        check_private(os.fstat(stream.fileno()))
        if os.name == "nt":
            import msvcrt

            dhan_windows_acl.verify_private(lock_path, protected=False)

            def acquire():
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            def acquire():
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

        deadline = time.monotonic() + 15
        while True:
            check_cancelled(stopped)
            try:
                acquire()
                break
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                    raise
                if time.monotonic() >= deadline:
                    raise AuthError("Dhan authentication is busy. Try again shortly.") from None
                if stopped is None:
                    time.sleep(.05)
                else:
                    stopped.wait(.05)
        # Closing the descriptor releases the OS lock, including on process exit.
        check_cancelled(stopped)
        yield


def write_state(path, state):
    # Like dhan-bot, publish via a same-directory temporary file and atomic replace.
    check_state_path(path.parent, directory=True)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".dhan-token-", suffix=".tmp")
    temporary = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            if os.name == "nt":
                dhan_windows_acl.protect_file(temporary)
            json.dump(state, stream)
            stream.flush()
            os.fsync(stream.fileno())
        for attempt in range(5):
            try:
                os.replace(name, path)
                break
            except OSError as exc:
                if getattr(exc, "winerror", None) not in (5, 32, 33) or attempt == 4:
                    raise
                time.sleep(.05)
        if os.name == "nt":
            dhan_windows_acl.verify_private(path)
        else:
            fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)


class DhanAuth:
    def __init__(self, client_id="", token="", pin="", secret="", *, directory=None):
        self._client_id = client_id
        self._seed = token
        self._pin = pin
        self._secret = secret
        self._directory = Path(directory or default_cache_directory()).absolute()
        self._path = self._directory / "dhan-token.json"
        self._can_generate = bool(pin and secret)
        self._binding = hashlib.sha256(json.dumps([client_id, token, self._can_generate]).encode()).hexdigest()
        self._verified = None
        self.configured = bool(CLIENT.fullmatch(client_id) and (TOKEN.fullmatch(token) or self._can_generate)
                               and (not token or TOKEN.fullmatch(token))
                               and (not (pin or secret) or (self._can_generate and re.fullmatch(r"[0-9]+", pin))))

    @classmethod
    def from_env(cls, env_file=ENV_FILE):
        path = Path(os.environ.get("DHAN_ENV_FILE") or env_file)
        try:
            values = dotenv_values(path, interpolate=False, encoding="utf-8-sig") if path.exists() else {}
        except (OSError, UnicodeError):
            values = {}

        def setting(name):
            return (os.environ.get(name, values.get(name)) or "").strip()

        return cls(setting("DHAN_CLIENT_ID"), setting("DHAN_ACCESS_TOKEN"), setting("DHAN_PIN"),
                   setting("DHAN_TOTP_SECRET"), directory=setting("DHAN_AUTH_CACHE_DIR") or None)

    def _state(self):
        try:
            check_state_path(self._directory, directory=True)
            check_state_path(self._path)
            with self._path.open(encoding="utf-8") as stream:
                state = json.loads(stream.read(MAX_BODY + 1))
        except FileNotFoundError:
            state = None
        except (ValueError, RecursionError):
            raise AuthError("Dhan token cache is invalid. Check backend token storage.") from None
        if state is not None:
            if (not isinstance(state, dict) or not isinstance(state.get("token"), str)
                    or (state["token"] and not TOKEN.fullmatch(state["token"]))
                    or (state.get("expires_at") is not None and not valid_timestamp(state["expires_at"]))
                    or type(state.get("rejected")) is not bool or type(state.get("retry_at")) is not int):
                raise AuthError("Dhan token cache is invalid. Check backend token storage.")
            if state.get("binding") == self._binding:
                return state
        return {"binding": self._binding, "token": self._seed, "expires_at": token_expiry(self._seed),
                "rejected": False, "retry_at": 0}

    def _issue(self, current, *, before_request, stopped=None):
        headers = {"Accept": "application/json"}
        if self._can_generate:
            # Reuse dhan-bot's guard against submitting a code about to roll over.
            try:
                totp = pyotp.TOTP(self._secret)
                remaining = totp.interval - time.time() % totp.interval
                if remaining < 3:
                    if stopped is None:
                        time.sleep(remaining + .2)
                    else:
                        stopped.wait(remaining + .2)
                        check_cancelled(stopped)
                code = totp.now()
            except (ValueError, TypeError):
                raise AuthError("Dhan TOTP configuration is invalid.") from None
            params = urlencode({"dhanClientId": self._client_id, "pin": self._pin, "totp": code})
            request = Request(f"{GENERATE}?{params}", headers=headers, method="POST")
        else:
            request = Request(RENEW, headers={**headers, "access-token": current, "dhanClientId": self._client_id})
        before_request()
        payload = auth_request(request)
        token = payload.get("accessToken") if isinstance(payload, dict) else None
        if (not isinstance(token, str) or not TOKEN.fullmatch(token) or token == current
                or str(payload.get("dhanClientId", self._client_id)) != self._client_id):
            raise AuthError("Dhan did not issue a valid replacement token.")
        expiries = [value for value in (token_expiry(token), response_expiry(payload)) if valid_timestamp(value)]
        if not expiries or min(expiries) <= time.time() + REFRESH_MARGIN:
            raise AuthError("Dhan did not issue a replacement token with usable expiry.")
        return token, min(expiries)

    @staticmethod
    def _active(state, now):
        expiry = state["expires_at"]
        return bool(state["token"] and not state["rejected"] and (expiry is None or expiry > now))

    def _credentials(self, state):
        return Credentials(self._client_id, state["token"], state["expires_at"])

    def get(self, rejected=None, *, stopped=None):
        check_cancelled(stopped)
        if not self.configured:
            raise AuthError("Configure Dhan authentication on the backend.")
        try:
            if rejected is None:
                # Readers can use a complete published token without contending with
                # writers. Recheck under the process lock before any mutation.
                state = self._state()
                now = time.time()
                expiry = state["expires_at"]
                if self._active(state, now) and (expiry is None or expiry > now + REFRESH_MARGIN):
                    check_cancelled(stopped)
                    return self._credentials(state)
            with token_lock(self._directory, stopped=stopped):
                state = self._state()
                now = int(time.time())
                newly_rejected = rejected is not None and state["token"] == rejected.token and not state["rejected"]
                if newly_rejected:
                    state["rejected"] = True
                active = self._active(state, now)
                expiry = state["expires_at"]
                check_cancelled(stopped)
                if active and (expiry is None or expiry > now + REFRESH_MARGIN or state["retry_at"] > now):
                    return self._credentials(state)
                if not self._can_generate and not active:
                    if newly_rejected:
                        write_state(self._path, state)
                    raise AuthError("Dhan access token expired or was rejected. Update backend credentials.")
                if state["retry_at"] > now:
                    if newly_rejected:
                        write_state(self._path, state)
                    raise AuthError("Dhan authentication is cooling down after a failed attempt.")
                def begin_issue():
                    # This cancellation check is the launch boundary. Once it is
                    # passed, finish the shared cache transaction even if the run stops.
                    check_cancelled(stopped)
                    state["retry_at"] = int(time.time()) + COOLDOWN
                    write_state(self._path, state)

                try:
                    token, expiry = self._issue(state["token"], before_request=begin_issue, stopped=stopped)
                except AuthError:
                    check_cancelled(stopped)
                    if state["retry_at"] <= now:
                        begin_issue()  # Retain cooldown on local preparation failure.
                    if self._active(state, time.time()):
                        return self._credentials(state)
                    raise
                state.update(token=token, expires_at=expiry, rejected=False, retry_at=0)
                write_state(self._path, state)
                check_cancelled(stopped)
                return self._credentials(state)
        except AuthCancelled:
            raise
        except OSError:
            raise AuthError("Dhan could not access private backend token storage.") from None

    def reject(self, credentials, *, stopped=None):
        """Stop reusing the rejected token without invalidating a peer's replacement."""
        check_cancelled(stopped)
        try:
            with token_lock(self._directory, stopped=stopped):
                state = self._state()
                check_cancelled(stopped)
                if self._verified == credentials.token:
                    self._verified = None
                if state["token"] == credentials.token:
                    state.update(rejected=True, retry_at=int(time.time()) + COOLDOWN)
                    write_state(self._path, state)
        except AuthCancelled:
            raise
        except OSError:
            raise AuthError("Dhan could not access private backend token storage.") from None

    def verified(self, credentials):
        self._verified = credentials.token

    def refresh_due(self, credentials):
        return credentials.expires_at is not None and credentials.expires_at <= time.time() + REFRESH_MARGIN

    def status(self):
        result = {"state": "not_configured", "client_id": "********" if self._client_id else None}
        if not self.configured:
            return result
        try:
            state = self._state()
        except (OSError, AuthError):
            return {**result, "state": "unavailable"}
        if self._active(state, time.time()):
            name = "connected" if state["token"] == self._verified else "configured"
        elif state["rejected"] or state["retry_at"] > time.time():
            name = "unavailable"
        else:
            name = "configured" if self._can_generate else "expired"
        return {**result, "state": name}
