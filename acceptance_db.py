"""Private SQLite storage for the experimental historical-paper server."""

import json
import os
import sqlite3
import stat
import threading
from contextlib import closing
from pathlib import Path
from uuid import uuid4

if os.name == "nt":
    import msvcrt

    import dhan_windows_acl
else:
    import fcntl


APPLICATION_ID = 0x4E475745
MARKER = ".historical-paper-identity"
TABLE = "historical_paper_acceptance_identity"
BINARY = getattr(os, "O_BINARY", 0)
NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


class IsolationError(sqlite3.OperationalError):
    """The private acceptance identity could no longer be established."""


def private_identity(path, *, directory=False):
    info = path.lstat()
    expected = stat.S_ISDIR if directory else stat.S_ISREG
    if (not expected(info.st_mode) or not info.st_ino
            or (not directory and info.st_nlink != 1)):
        raise IsolationError("Acceptance storage must use private, unaliased files and directories.")
    if os.name == "nt":
        dhan_windows_acl.verify_private(path, directory=directory, protected=directory)
    elif info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise IsolationError("Acceptance storage must be accessible only to its owner.")
    return [info.st_dev, info.st_ino]


def exclusive_file(path, content):
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | BINARY | NOFOLLOW, 0o600), "wb") as stream:
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())


class AcceptanceDatabase:
    """Keep a process lease and check the inode and SQL authorization on each connection."""

    def __init__(self, path):
        self.path = Path(path).absolute()
        self.directory = self.path.parent
        self.marker_path = self.directory / MARKER
        self.mutex = threading.Lock()
        self.marker = None
        self.failed = False
        try:
            if self.path.name == MARKER or self.path.resolve() != self.path:
                raise IsolationError("Acceptance database paths cannot use aliases.")
            if not self.directory.exists():
                if os.name == "nt":
                    dhan_windows_acl.create_private_directory(self.directory)
                else:
                    self.directory.mkdir(mode=0o700)
            directory_id = private_identity(self.directory, directory=True)
            contents = {item.name for item in self.directory.iterdir()}
            if not contents:
                self.initialize(directory_id)
            elif contents != {self.path.name, MARKER}:
                raise IsolationError("Choose an empty, dedicated acceptance directory or reuse one created by this version.")

            self.identity = private_identity(self.path)
            self.directory_id = directory_id
            self.marker_id = private_identity(self.marker_path)
            self.marker = os.fdopen(os.open(self.marker_path, os.O_RDWR | BINARY | NOFOLLOW), "rb+", buffering=0)
            marker_info = os.fstat(self.marker.fileno())
            if [marker_info.st_dev, marker_info.st_ino] != self.marker_id or marker_info.st_nlink != 1:
                raise IsolationError("The acceptance authorization file changed during open.")
            if os.name == "nt":
                msvcrt.locking(self.marker.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(self.marker, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.authorization = json.loads(self.marker.read(4096))
            expected = {"directory": directory_id, "file": self.identity, "name": self.path.name,
                        "authorization": self.authorization["authorization"]}
            if self.authorization != expected or not isinstance(expected["authorization"], str):
                raise IsolationError("Acceptance storage does not match its recorded file identity.")
        except (OSError, sqlite3.Error, ValueError, KeyError, TypeError) as exc:
            self.close()
            if isinstance(exc, IsolationError):
                raise
            raise IsolationError("Could not establish the private acceptance database identity.") from None

    def initialize(self, directory_id):
        authorization = uuid4().hex
        # Generate the initial database image off-disk. Never open an unknown
        # disk database with write permissions to install the marker.
        with closing(sqlite3.connect(":memory:")) as db, db:
            db.execute(f"pragma application_id={APPLICATION_ID}")
            db.execute(f"create table {TABLE}(authorization text not null)")
            db.execute(f"insert into {TABLE} values (?)", (authorization,))
            db.commit()
            exclusive_file(self.path, db.serialize())
        marker = {"directory": directory_id, "file": private_identity(self.path), "name": self.path.name,
                  "authorization": authorization}
        exclusive_file(self.marker_path, json.dumps(marker).encode())

    def validate_path(self, *, opening=False):
        try:
            if (self.failed or self.marker is None or self.path.resolve() != self.path
                    or private_identity(self.directory, directory=True) != self.directory_id
                    or private_identity(self.path) != self.identity
                    or private_identity(self.marker_path) != self.marker_id):
                raise IsolationError("The acceptance database or authorization file changed identity.")
            self.marker.seek(0)
            if json.loads(self.marker.read(4096)) != self.authorization:
                raise IsolationError("The private acceptance authorization changed.")
            allowed = {self.path.name, MARKER}
            if not opening:
                journal = self.path.with_name(self.path.name + "-journal")
                if os.path.lexists(journal):
                    private_identity(journal)
                    allowed.add(journal.name)
            if {item.name for item in self.directory.iterdir()} != allowed:
                raise IsolationError("Unexpected acceptance storage contents or SQLite recovery files.")
        except (OSError, ValueError) as exc:
            self.failed = True
            raise IsolationError("Could not revalidate private acceptance storage.") from exc
        except IsolationError:
            self.failed = True
            raise

    def connect(self):
        self.mutex.acquire()
        db = None
        try:
            self.validate_path(opening=True)
            db = sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True, timeout=10, factory=AcceptanceConnection)
            db.owner = self
            db.check_authorization(opening=True)
            db.set_authorizer(authorize)
            return db
        except BaseException:
            if db is not None:
                db.close()
            else:
                self.mutex.release()
            raise

    def close(self):
        with self.mutex:
            if self.marker is not None:
                self.marker.close()
                self.marker = None


def authorize(action, name, value, database, trigger):
    if action in (sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH):
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_PRAGMA and value is not None and name != "busy_timeout":
        return sqlite3.SQLITE_DENY
    if ((action in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE, sqlite3.SQLITE_DROP_TABLE)
         and name == TABLE) or (action == sqlite3.SQLITE_ALTER_TABLE and value == TABLE)):
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


class AcceptanceConnection(sqlite3.Connection):
    """Release the file-store lease on close, and fail before mutations or commit."""

    owner = None

    def check_authorization(self, *, opening=False):
        owner = self.owner
        if owner is None:
            raise sqlite3.ProgrammingError("Cannot operate on a closed acceptance connection.")
        owner.validate_path(opening=opening)
        execute = super().execute
        try:
            if opening:
                execute("pragma query_only=on")
            databases = execute("pragma database_list").fetchall()
            if (len(databases) != 1 or databases[0][1] != "main" or Path(databases[0][2]) != owner.path
                    or execute("pragma application_id").fetchone() != (APPLICATION_ID,)
                    or execute("pragma journal_mode").fetchone() != ("delete",)
                    or execute(f"select authorization from {TABLE}").fetchall() != [(owner.authorization["authorization"],)]):
                raise IsolationError("SQLite did not open the authorized acceptance database.")
            owner.validate_path(opening=opening)
            if opening:
                execute("pragma query_only=off")
        except sqlite3.Error as exc:
            owner.failed = True
            raise IsolationError("The opened SQLite connection could not be authorized.") from exc

    def execute(self, sql, parameters=()):
        self.check_authorization()
        return super().execute(sql, parameters)

    def executemany(self, sql, parameters):
        self.check_authorization()
        return super().executemany(sql, parameters)

    def executescript(self, script):
        self.check_authorization()
        return super().executescript(script)

    def commit(self):
        self.check_authorization()
        return super().commit()

    def __exit__(self, exc_type, exc, traceback):
        if exc_type is None:
            try:
                self.check_authorization()
            except IsolationError:
                self.rollback()
                raise
        return super().__exit__(exc_type, exc, traceback)

    def close(self):
        owner, self.owner = self.owner, None
        try:
            super().close()
        finally:
            if owner is not None:
                owner.mutex.release()
