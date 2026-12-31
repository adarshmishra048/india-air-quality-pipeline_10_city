"""Filesystem and schema protection for notification history."""

import os
import stat

from pathlib import Path


class LedgerSecurityError(RuntimeError):
    """Raised when notification ledger security checks fail."""


EXPECTED_COLUMNS = {
    "notifications": (
        "event_id",
        "event_sha256",
        "event_type",
        "occurred_at_utc",
        "stage",
        "reason_code",
        "reserved_at_utc",
    ),
    "outcomes": (
        "event_id",
        "status",
        "message_id",
        "completed_at_utc",
    ),
}


EXPECTED_TRIGGERS = frozenset(
    {
        "prevent_notifications_update",
        "prevent_notifications_delete",
        "prevent_outcomes_update",
        "prevent_outcomes_delete",
    }
)


def validate_path(path, *, allow_missing=False):
    """Reject unsafe database paths."""

    path = Path(path).absolute()

    for parent in path.parents:
        if parent.is_symlink():
            raise LedgerSecurityError("Symbolic-link ledger directory rejected.")

    try:
        metadata = path.lstat()

    except FileNotFoundError:
        if allow_missing is True:
            return path

        raise LedgerSecurityError("Notification ledger does not exist.") from None

    if not stat.S_ISREG(metadata.st_mode):
        raise LedgerSecurityError("Notification ledger must be a regular file.")

    if metadata.st_uid != os.getuid():
        raise LedgerSecurityError("Unexpected notification ledger owner.")

    if metadata.st_nlink != 1:
        raise LedgerSecurityError("Hard-linked notification ledger rejected.")

    if stat.S_IMODE(metadata.st_mode) != 0o600:
        raise LedgerSecurityError("Unsafe notification ledger permissions.")

    return path


def prepare_file(path):
    """Create a private database file without overwriting."""

    path = validate_path(
        path,
        allow_missing=True,
    )

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700,
    )

    try:
        descriptor = os.open(
            path,
            os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
            0o600,
        )

    except FileExistsError:
        return validate_path(path)

    try:
        os.fchmod(descriptor, 0o600)
        os.fsync(descriptor)

    finally:
        os.close(descriptor)

    return validate_path(path)


def validate_schema(connection):
    """Validate expected database objects and columns."""

    objects = connection.execute("""
        SELECT type, name, tbl_name
        FROM sqlite_master
        WHERE name NOT LIKE 'sqlite_%'
    """).fetchall()

    tables = {row[1] for row in objects if row[0] == "table"}

    triggers = {row[1] for row in objects if row[0] == "trigger"}

    if tables != set(EXPECTED_COLUMNS):
        raise LedgerSecurityError("Unexpected notification ledger tables.")

    if triggers != EXPECTED_TRIGGERS:
        raise LedgerSecurityError("Unexpected notification ledger triggers.")

    if len(objects) != (len(EXPECTED_COLUMNS) + len(EXPECTED_TRIGGERS)):
        raise LedgerSecurityError("Unexpected notification ledger objects.")

    for table, expected in EXPECTED_COLUMNS.items():
        rows = connection.execute(f"PRAGMA table_info({table})").fetchall()

        actual = tuple(row[1] for row in rows)

        if actual != expected:
            raise LedgerSecurityError("Unexpected notification ledger columns.")

        if rows[0][5] != 1:
            raise LedgerSecurityError("Invalid notification ledger primary key.")

    for row in objects:
        if row[0] != "trigger":
            continue

        expected_table = (
            "notifications"
            if row[1].startswith("prevent_notifications_")
            else "outcomes"
        )

        if row[2] != expected_table:
            raise LedgerSecurityError("Unexpected trigger target.")

    validate_trigger_definitions(connection)
    validate_database_integrity(connection)

    foreign_keys = connection.execute(
        "PRAGMA foreign_key_check"
    ).fetchall()

    if foreign_keys:
        raise LedgerSecurityError("Notification ledger foreign key violation.")


def normalize_sql(sql):
    """Normalize schema formatting without changing SQL tokens."""

    if type(sql) is not str:
        raise LedgerSecurityError(
            "Missing schema SQL definition."
        )

    return " ".join(sql.split())


def validate_trigger_definitions(connection):
    """Reject modified immutability trigger definitions."""

    rows = connection.execute(
        """
        SELECT name, sql
        FROM sqlite_master
        WHERE type = 'trigger'
        """
    ).fetchall()

    actual = {
        row[0]: normalize_sql(row[1])
        for row in rows
    }

    expected = {}

    for table in ("notifications", "outcomes"):
        for operation in ("UPDATE", "DELETE"):
            name = f"prevent_{table}_{operation.lower()}"

            sql = f"""
                CREATE TRIGGER {name}
                BEFORE {operation} ON {table}
                BEGIN
                    SELECT RAISE(
                        ABORT,
                        'Immutable notification history'
                    );
                END
            """

            expected[name] = normalize_sql(sql)

    if actual != expected:
        raise LedgerSecurityError(
            "Notification trigger definition mismatch."
        )


def validate_database_integrity(connection):
    """Check SQLite database integrity."""

    result = connection.execute(
        "PRAGMA quick_check"
    ).fetchall()

    if len(result) != 1 or result[0][0] != "ok":
        raise LedgerSecurityError(
            "Notification database integrity check failed."
        )
