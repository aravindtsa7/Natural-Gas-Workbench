# Dhan authentication and Ubuntu AWS deployment

## Backend configuration

Copy `.env.example` to `.env` in a private checkout. On Windows, install `requirements.txt`, then restrict the new file to the account running the Workbench, SYSTEM and Administrators before editing it. Run the command from the checkout under the same account that runs the app. It updates the ACL without reading the file contents.

```powershell
if (-not (Test-Path -LiteralPath .env)) { Copy-Item -LiteralPath .env.example -Destination .env }
.\.venv\Scripts\python.exe -c "from pathlib import Path; from dhan_windows_acl import protect_file; protect_file(Path('.env'))"
```

On Linux, use `chmod 600 .env` before adding credentials. You can also inject the variables below into the backend process. Process environment values take precedence. Restart the Workbench after changing its configuration. `DHAN_ENV_FILE` optionally points to an alternate dotenv file.

| Variable | Purpose |
| --- | --- |
| `DHAN_CLIENT_ID` | Dhan account client ID. Required for authenticated market data. |
| `DHAN_ACCESS_TOKEN` | Optional bootstrap token when PIN and TOTP are configured. For token-only operation, use an active token issued by Dhan Web. |
| `DHAN_PIN` | Dhan login PIN. Set alongside the TOTP secret, preserving any leading zero. |
| `DHAN_TOTP_SECRET` | Base32 seed from Dhan's TOTP setup. Keep the host clock synchronized. |
| `DHAN_AUTH_CACHE_DIR` | Optional private directory for the shared token cache and lock. Point processes using the same Dhan configuration to the same local directory. |

Dhan Web access tokens are valid for 24 hours. With PIN and TOTP configured, the Workbench generates a token when needed and replaces a token near expiry or after a provider authentication rejection. Token-only operation renews an active Dhan Web token as it approaches expiry. If it expires while the Workbench is idle, or Dhan rejects it, supply a new Dhan Web token and restart. A token with unknown expiry can be used until the provider rejects it, but cannot be scheduled for proactive renewal. [Dhan token generation](https://docs.dhanhq.co/markdown/api/v2/authentication/generate-token.md) · [Dhan token renewal](https://docs.dhanhq.co/markdown/api/v2/authentication/renew-token.md)

Refresh runs on market-data use, including when an open WebSocket approaches expiry. The WebSocket reconnects and warms up again after token rotation. An authentication rejection permits one retry with a replacement token. Entitlement, rate-limit and transport failures follow the existing market-data policies. The masked status reports local configuration and observed authentication. Opening a status page does not contact Dhan. The Live-Data Paper panel separately reports whether the feed is connected.

The cache contains the current token and expiry metadata. The default is `%LOCALAPPDATA%\Natural-Gas-Workbench\dhan-auth` on Windows and `$XDG_STATE_HOME/natural-gas-workbench/dhan-auth` or `~/.local/state/natural-gas-workbench/dhan-auth` on Linux. Keep it on a local filesystem with one directory per account/configuration. On Linux the process owner must own the directory and files, with modes `0700` for the directory and `0600` for the files. On Windows the app creates the cache with a protected ACL granting access only to the backend account, SYSTEM and Administrators. It checks the ACL when reading the cache and when replacing the token. For an older cache that fails the ACL check, stop the Workbench and select a new, nonexistent cache directory under a private parent using `DHAN_AUTH_CACHE_DIR`. Exclude the environment and token cache from source control, shared folders and general-purpose backups.

The isolated WebSocket and REST diagnostics accept `--self-test` for offline fixtures. Live diagnostics use `--market-open` with backend credentials and keep their intentional one-shot transport behavior. The SDK control additionally requires `dhanhq==2.3.0` and `websockets==17.3`.

## Ubuntu on AWS EC2

The unit targets Ubuntu EC2 and requires CPython **3.14.4**. It uses `127.0.0.1:8502`. Leave port `8502` closed to inbound traffic in the EC2 security group and host firewall. Use an SSH tunnel from your workstation. Dhan Data API entitlement is needed when you choose to use live market data. [Dhan Data API entitlement](https://dhan.co/support/platforms/dhanhq-api/is-a-data-api-subscription-required/)

### 1. Transfer the reviewed revision

From Git Bash or a Linux shell on your workstation, set the reviewed Git revision and your EC2 SSH destination. Keep the staging path printed by the transfer command. The archive includes files in that revision.

```bash
REVISION='replace-with-reviewed-revision'
EC2='ubuntu@replace-with-ec2-host'
set -o pipefail
git archive --format=tar "$REVISION" | ssh "$EC2" 'set -e; stage=$(mktemp -d "$HOME/workbench-release.XXXXXXXX"); tar -xf - -C "$stage"; printf "%s\n" "$stage"'
ssh "$EC2"
```

### 2. Select and verify the EC2 interpreter

On EC2, list absolute paths to exact-version candidates. This check uses installed interpreters and does not install or change a Python version. If the loop prints no path, locate the host's existing 3.14.4 installation and verify it before continuing.

```bash
while IFS= read -r candidate; do
  "$candidate" -I -c 'import os, sys; sys.exit(1) if sys.version_info[:3] != (3, 14, 4) else print(os.path.realpath(sys.executable))'
done < <({ type -aP python3.14 python3 2>/dev/null; command -v uv >/dev/null && UV_PYTHON_DOWNLOADS=never uv python find 3.14.4 2>/dev/null; } | awk '!seen[$0]++')
```

The target EC2 host was checked with `/usr/bin/python3.14` at **3.14.4**. The executable and `/usr/lib/python3.14` are root-owned, and `python3.14-venv` is installed. Recheck before creating the venv. If the interpreter or standard library moves under `/home`, `/root` or `/run/user`, provision the same version in a root-owned system directory and repeat the check. `ProtectHome=true` hides those paths from the unit, including when a venv links back to a Python installed there. [systemd execution settings](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html#ProtectHome=)

```bash
set -e
PYTHON_BIN=$(readlink -f -- /usr/bin/python3.14)
case "$PYTHON_BIN" in /home/*|/root/*|/run/user/*) printf '%s\n' 'Python is under a path hidden by ProtectHome' >&2; exit 1;; esac
test "$(stat -c %u "$PYTHON_BIN")" = 0
namei -l "$PYTHON_BIN"
"$PYTHON_BIN" -I -c 'import sys; sys.exit(0 if sys.version_info[:3] == (3, 14, 4) else "Python 3.14.4 is required")'
command -v rsync >/dev/null || { sudo apt-get update && sudo apt-get install -y rsync; }
id -u ngworkbench >/dev/null 2>&1 || sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin ngworkbench
sudo systemd-run --wait --pipe --collect -p User=ngworkbench -p Group=ngworkbench \
  -p ProtectHome=true -p ProtectSystem=strict "$PYTHON_BIN" -I -c \
  'import ensurepip, sqlite3, ssl, sys, venv; sys.exit(0 if sys.version_info[:3] == (3, 14, 4) else "Unexpected Python version")'
```

### 3. Prepare persistent state and back up an existing database

Set `RELEASE` to the staging directory printed in step 1. On upgrades, stop only the Workbench unit before the backup or code replacement. The backup command uses SQLite's backup API and a root-owned private directory. A fresh installation skips the backup automatically.

```bash
RELEASE='/replace-with-staged-release-directory'
APP=/opt/natural-gas-workbench
STATE=/var/lib/natural-gas-workbench
CREDENTIAL=/etc/natural-gas-workbench/dhan.env
test -f "$RELEASE/app.py" && test -f "$RELEASE/deploy/natural-gas-workbench.service" || exit 1
if systemctl cat natural-gas-workbench.service >/dev/null 2>&1; then
  sudo systemctl stop natural-gas-workbench.service
fi
sudo install -d -o ngworkbench -g ngworkbench -m 0700 "$STATE"
if sudo test -f "$STATE/workbench.sqlite"; then
  sudo install -d -o root -g root -m 0700 /var/backups/natural-gas-workbench
  sudo "$PYTHON_BIN" -I - "$STATE/workbench.sqlite" /var/backups/natural-gas-workbench <<'PY'
import datetime as dt
import os
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

os.umask(0o077)
source, directory = map(Path, sys.argv[1:])
stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
backup = directory / f"workbench-{stamp}.sqlite"
with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as db, closing(sqlite3.connect(backup)) as output:
    db.backup(output)
print(backup)
PY
fi
ss -ltn '( sport = :8502 )'
```

Before starting the Workbench, resolve any listener already using `8502`. To migrate a database to a fresh host, privately transfer a consistent backup and install it as `/var/lib/natural-gas-workbench/workbench.sqlite` with owner `ngworkbench:ngworkbench` and mode `0600`. Check that the destination is absent before copying.

### 4. Install root-owned code, venv and credential source

This synchronization removes obsolete code from the fixed application directory. The persistent database and token cache live separately in `/var/lib`. Rebuild the application venv while the Workbench is stopped. Systemd loads the root-only file into the service credential directory and passes only the file path through `DHAN_ENV_FILE`. [systemd credentials](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html#LoadCredential=)

```bash
sudo install -d -o root -g root -m 0755 "$APP"
sudo rsync -a --delete --chown=root:root --chmod=D755,F644 --exclude='/.venv/' "$RELEASE/" "$APP/"
sudo "$PYTHON_BIN" -I -m venv --clear "$APP/.venv"
sudo -H "$APP/.venv/bin/python" -I -m pip install --require-virtualenv -r "$APP/requirements.txt"
unexpected=$(sudo find "$APP" \( -type f -o -type d \) \( ! -user root -o ! -group root -o -perm /022 \) -print -quit)
test -z "$unexpected"
writable=$(sudo -u ngworkbench find "$APP" -writable -print -quit)
test -z "$writable"
sudo -u ngworkbench "$APP/.venv/bin/python" -I -c 'import dotenv, pyotp, sqlite3, ssl, sys, websockets; print(sys.version.split()[0]); sys.exit(0 if sys.version_info[:3] == (3, 14, 4) else "Unexpected venv version")'

sudo install -d -o root -g root -m 0700 /etc/natural-gas-workbench
if sudo test -L "$CREDENTIAL"; then printf '%s\n' 'Expected a regular credential source' >&2; exit 1; fi
sudo test -e "$CREDENTIAL" || sudo install -o root -g root -m 0600 "$APP/.env.example" "$CREDENTIAL"
sudo chown root:root "$CREDENTIAL"
sudo chmod 0600 "$CREDENTIAL"
sudoedit "$CREDENTIAL"
sudo stat -c '%a %U:%G %n' "$CREDENTIAL" "$STATE"
timedatectl show -p NTPSynchronized
```

### 5. Verify the unit and check service health

```bash
sudo install -o root -g root -m 0644 "$APP/deploy/natural-gas-workbench.service" /etc/systemd/system/natural-gas-workbench.service
sudo systemd-analyze verify /etc/systemd/system/natural-gas-workbench.service
sudo systemctl daemon-reload
sudo systemctl enable --now natural-gas-workbench.service
sudo systemctl is-active natural-gas-workbench.service
sudo ss -ltnp '( sport = :8502 )'
curl --fail --silent --show-error --noproxy '*' -H 'Origin: http://127.0.0.1:8502' \
  -H 'Content-Type: application/json' --data '{}' http://127.0.0.1:8502/api/dhan-status
sudo journalctl -u natural-gas-workbench.service -n 50 --no-pager
```

Confirm that the listener is `127.0.0.1:8502` and that the status response contains only masked account information. The status request reads local state. It does not contact Dhan or generate a token. If a later authorized market-data session creates the token cache, check ownership and modes with `sudo stat -c '%a %U:%G %n' "$STATE/dhan-auth" "$STATE/dhan-auth/dhan-token.json"`. Expect `0700` and `0600`, owned by `ngworkbench`.

From your workstation, open the tunnel and visit `http://127.0.0.1:8502`.

```bash
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:8502:127.0.0.1:8502 "$EC2"
```

### Rollback

If startup fails, stop the Workbench with `sudo systemctl stop natural-gas-workbench.service`. For an upgrade, transfer the previous known-good revision as in step 1, update `RELEASE`, and repeat the installation and health checks with that release's dependencies and service unit. Keep `/var/lib/natural-gas-workbench` and the root-only credential source in place. A code rollback retains the database. Restoring the backup is a separate decision because it would discard newer writes.

On a first deployment with no previous Workbench release, use `sudo systemctl disable --now natural-gas-workbench.service` and retain the private state directory for diagnosis. All service commands above apply only to Natural Gas Workbench.
