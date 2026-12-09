"""SQLite storage for bot subscribers and booking status snapshots."""

from __future__ import annotations

import json
import shutil
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator


SCHEMA_VERSION = "3"


def _connect(database_path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(database_path, timeout=15, isolation_level=None)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA busy_timeout = 15000")
    connection.execute("PRAGMA synchronous = FULL")
    return connection


@contextmanager
def _connection(database_path: Path) -> Iterator[sqlite3.Connection]:
    connection = _connect(database_path)
    try:
        yield connection
    finally:
        connection.close()


@contextmanager
def _transaction(connection: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    connection.execute("BEGIN IMMEDIATE")
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise


@contextmanager
def _read_transaction(connection: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    connection.execute("BEGIN")
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise


def initialize_database(
    database_path: Path,
    legacy_state_path: Path,
    default_subscriptions: list[str],
) -> dict | None:
    database_path.parent.mkdir(parents=True, exist_ok=True)
    legacy_state = None
    with _connection(database_path) as connection:
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute(
            "CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS users (
                chat_id TEXT PRIMARY KEY,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                monitoring_error_notifications INTEGER NOT NULL DEFAULT 0
            )"""
        )
        user_columns = {
            row["name"] for row in connection.execute("PRAGMA table_info(users)").fetchall()
        }
        if "monitoring_error_notifications" not in user_columns:
            connection.execute(
                "ALTER TABLE users ADD COLUMN monitoring_error_notifications INTEGER NOT NULL DEFAULT 0"
            )
        if "settings_revision" not in user_columns:
            connection.execute("ALTER TABLE users ADD COLUMN settings_revision INTEGER NOT NULL DEFAULT 1")
        connection.execute(
            """CREATE TABLE IF NOT EXISTS subscriptions (
                chat_id TEXT NOT NULL REFERENCES users(chat_id) ON DELETE CASCADE,
                excursion_key TEXT NOT NULL,
                mode TEXT NOT NULL CHECK (mode IN ('group', 'individual')),
                created_at TEXT NOT NULL,
                PRIMARY KEY (chat_id, excursion_key, mode)
            )"""
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS statuses (
                excursion_key TEXT NOT NULL,
                mode TEXT NOT NULL CHECK (mode IN ('group', 'individual')),
                payload_json TEXT NOT NULL,
                checked_at TEXT NOT NULL DEFAULT '',
                PRIMARY KEY (excursion_key, mode)
            )"""
        )
        connection.execute(
            "CREATE INDEX IF NOT EXISTS subscriptions_by_mode ON subscriptions(excursion_key, mode)"
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS notification_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                chat_id TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'processing', 'sent')),
                attempts INTEGER NOT NULL DEFAULT 0,
                available_at REAL NOT NULL DEFAULT 0,
                lease_until REAL NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                sent_at TEXT NOT NULL DEFAULT '',
                UNIQUE(event_id, chat_id)
            )"""
        )
        outbox_columns = {
            row["name"] for row in connection.execute("PRAGMA table_info(notification_outbox)").fetchall()
        }
        if "status_key" not in outbox_columns:
            connection.execute("ALTER TABLE notification_outbox ADD COLUMN status_key TEXT NOT NULL DEFAULT ''")
        if "status_checked_at" not in outbox_columns:
            connection.execute("ALTER TABLE notification_outbox ADD COLUMN status_checked_at TEXT NOT NULL DEFAULT ''")
        connection.execute(
            "CREATE INDEX IF NOT EXISTS notification_outbox_ready "
            "ON notification_outbox(state, available_at, lease_until, id)"
        )
        connection.execute(
            "CREATE TABLE IF NOT EXISTS processed_updates (update_id INTEGER PRIMARY KEY, processed_at TEXT NOT NULL)"
        )

        imported = connection.execute(
            "SELECT value FROM metadata WHERE key = 'legacy_state_imported'"
        ).fetchone()
        if imported:
            migration_result = None
        else:
            if legacy_state_path.exists():
                try:
                    legacy_state = json.loads(legacy_state_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError) as error:
                    raise RuntimeError(
                        f"Не удалось прочитать старый файл состояния {legacy_state_path}: {error}"
                    ) from error
                if not isinstance(legacy_state, dict):
                    raise RuntimeError(
                        f"Старый файл состояния {legacy_state_path} должен содержать JSON-объект."
                    )
            migration_result = _import_legacy_state(connection, legacy_state, default_subscriptions)

    if migration_result is not None and legacy_state is not None:
        backup_path = legacy_state_path.with_name(
            f"{legacy_state_path.name}.pre-sqlite-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
        )
        shutil.copy2(legacy_state_path, backup_path)
        legacy_state_path.unlink(missing_ok=True)
        migration_result["backup_path"] = str(backup_path)

    return migration_result


def _import_legacy_state(
    connection: sqlite3.Connection,
    legacy_state: dict | None,
    default_subscriptions: list[str],
) -> dict | None:
    legacy_state = legacy_state or {}
    subscribers = legacy_state.get("subscribers", {})
    if not isinstance(subscribers, dict):
        subscribers = {}
    if legacy_state.get("chat_id") is not None and not subscribers:
        subscribers = {str(legacy_state["chat_id"]): default_subscriptions}

    imported_users = 0
    imported_subscriptions = 0
    imported_statuses = 0
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with _transaction(connection):
        already_imported = connection.execute(
            "SELECT 1 FROM metadata WHERE key = 'legacy_state_imported'"
        ).fetchone()
        if already_imported:
            return None

        for chat_id, selections in subscribers.items():
            chat_key = str(chat_id)
            connection.execute(
                "INSERT OR IGNORE INTO users(chat_id, created_at, updated_at) VALUES (?, ?, ?)",
                (chat_key, now, now),
            )
            imported_users += connection.execute("SELECT changes()").fetchone()[0]
            for selection in selections if isinstance(selections, list) else []:
                excursion_key, separator, mode = str(selection).rpartition("|")
                if not separator or not excursion_key or mode not in ("group", "individual"):
                    continue
                cursor = connection.execute(
                    """INSERT OR IGNORE INTO subscriptions(chat_id, excursion_key, mode, created_at)
                    VALUES (?, ?, ?, ?)""",
                    (chat_key, excursion_key, mode, now),
                )
                imported_subscriptions += cursor.rowcount

        legacy_statuses = legacy_state.get("statuses", {})
        if not isinstance(legacy_statuses, dict):
            legacy_statuses = {}
        for status_key, payload in legacy_statuses.items():
            excursion_key, separator, mode = str(status_key).rpartition("|")
            if not separator or not excursion_key or mode not in ("group", "individual"):
                continue
            if not isinstance(payload, dict):
                continue
            checked_at = str(payload.get("checked_at", ""))
            connection.execute(
                """INSERT OR IGNORE INTO statuses(excursion_key, mode, payload_json, checked_at)
                VALUES (?, ?, ?, ?)""",
                (excursion_key, mode, json.dumps(payload, ensure_ascii=False), checked_at),
            )
            imported_statuses += connection.execute("SELECT changes()").fetchone()[0]

        connection.execute(
            "INSERT INTO metadata(key, value) VALUES ('schema_version', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (SCHEMA_VERSION,),
        )
        connection.execute(
            "INSERT INTO metadata(key, value) VALUES ('legacy_state_imported', '1')"
        )

    return {
        "users": imported_users,
        "subscriptions": imported_subscriptions,
        "statuses": imported_statuses,
    }


def get_subscriptions(database_path: Path, chat_id: str | int) -> set[str]:
    with _connection(database_path) as connection:
        rows = connection.execute(
            "SELECT excursion_key, mode FROM subscriptions WHERE chat_id = ?",
            (str(chat_id),),
        ).fetchall()
    return {f"{row['excursion_key']}|{row['mode']}" for row in rows}


def get_user_settings(database_path: Path, chat_id: str | int) -> tuple[set[str], str]:
    with _connection(database_path) as connection, _read_transaction(connection):
        row = connection.execute(
            "SELECT settings_revision FROM users WHERE chat_id = ?", (str(chat_id),)
        ).fetchone()
        selections = connection.execute(
            "SELECT excursion_key, mode FROM subscriptions WHERE chat_id = ?", (str(chat_id),)
        ).fetchall()
    version = str(row["settings_revision"]) if row else ""
    return {f"{item['excursion_key']}|{item['mode']}" for item in selections}, version


def get_subscribers_for_keys(database_path: Path, selections: set[str]) -> dict[str, list[str]]:
    parsed = []
    for selection in selections:
        excursion_key, separator, mode = selection.rpartition("|")
        if separator and excursion_key and mode in ("group", "individual"):
            parsed.append((excursion_key, mode))
    if not parsed:
        return {}

    subscribers: dict[str, list[str]] = {}
    with _connection(database_path) as connection, _read_transaction(connection):
        for offset in range(0, len(parsed), 300):
            chunk = parsed[offset:offset + 300]
            conditions = " OR ".join("(excursion_key = ? AND mode = ?)" for _ in chunk)
            parameters = [value for pair in chunk for value in pair]
            rows = connection.execute(
                f"SELECT chat_id, excursion_key, mode FROM subscriptions WHERE {conditions}",
                parameters,
            ).fetchall()
            for row in rows:
                subscribers.setdefault(row["chat_id"], []).append(
                    f"{row['excursion_key']}|{row['mode']}"
                )
    return subscribers


def get_all_subscription_keys(database_path: Path) -> set[str]:
    with _connection(database_path) as connection:
        rows = connection.execute(
            "SELECT DISTINCT excursion_key, mode FROM subscriptions"
        ).fetchall()
    return {f"{row['excursion_key']}|{row['mode']}" for row in rows}


def remap_subscription_keys(database_path: Path, key_mapping: dict[str, str]) -> int:
    migrated = 0
    with _connection(database_path) as connection, _transaction(connection):
        for old_key, new_key in key_mapping.items():
            if not old_key or not new_key or old_key == new_key:
                continue
            cursor = connection.execute(
                """INSERT OR IGNORE INTO subscriptions(chat_id, excursion_key, mode, created_at)
                SELECT chat_id, ?, mode, created_at FROM subscriptions WHERE excursion_key = ?""",
                (new_key, old_key),
            )
            migrated += cursor.rowcount
            connection.execute(
                "DELETE FROM subscriptions WHERE excursion_key = ?",
                (old_key,),
            )
        connection.execute(
            "INSERT INTO metadata(key, value) VALUES ('catalog_subscription_keys', '1') "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value"
        )
    return migrated


def get_subscription_statistics(database_path: Path) -> dict:
    with _connection(database_path) as connection, _read_transaction(connection):
        totals = connection.execute(
            "SELECT COUNT(DISTINCT chat_id) AS users, COUNT(*) AS subscriptions FROM subscriptions"
        ).fetchone()
        rows = connection.execute(
            """SELECT excursion_key, mode, COUNT(*) AS subscribers
            FROM subscriptions GROUP BY excursion_key, mode"""
        ).fetchall()
    return {
        "active_users": totals["users"],
        "subscription_count": totals["subscriptions"],
        "by_excursion_mode": {
            (row["excursion_key"], row["mode"]): row["subscribers"]
            for row in rows
        },
    }


def ensure_user(database_path: Path, chat_id: str | int) -> None:
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """INSERT INTO users(chat_id, created_at, updated_at) VALUES (?, ?, ?)
            ON CONFLICT(chat_id) DO NOTHING""",
            (str(chat_id), now, now),
        )


def get_monitoring_error_notifications(database_path: Path, chat_id: str | int) -> bool:
    with _connection(database_path) as connection:
        row = connection.execute(
            "SELECT monitoring_error_notifications FROM users WHERE chat_id = ?",
            (str(chat_id),),
        ).fetchone()
    return bool(row["monitoring_error_notifications"]) if row else False


def set_monitoring_error_notifications(
    database_path: Path,
    chat_id: str | int,
    enabled: bool,
) -> bool:
    chat_key = str(chat_id)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """INSERT OR IGNORE INTO users(chat_id, created_at, updated_at)
            VALUES (?, ?, ?)""",
            (chat_key, now, now),
        )
        connection.execute(
            """UPDATE users SET monitoring_error_notifications = ?, updated_at = ?
            WHERE chat_id = ?""",
            (int(enabled), now, chat_key),
        )
    return enabled


class SettingsConflictError(Exception):
    pass


def set_subscriptions(
    database_path: Path,
    chat_id: str | int,
    selections: set[str],
    expected_updated_at: str | None = None,
    return_revision: bool = False,
) -> set[str] | tuple[set[str], str]:
    chat_key = str(chat_id)
    now = datetime.now(timezone.utc).isoformat(timespec="microseconds")
    parsed = set()
    for selection in selections:
        excursion_key, separator, mode = selection.rpartition("|")
        if not separator or not excursion_key or mode not in ("group", "individual"):
            raise ValueError(f"Invalid subscription key: {selection}")
        parsed.add((excursion_key, mode))

    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            "INSERT OR IGNORE INTO users(chat_id, created_at, updated_at) VALUES (?, ?, ?)",
            (chat_key, now, now),
        )
        current = connection.execute(
            "SELECT settings_revision FROM users WHERE chat_id = ?", (chat_key,)
        ).fetchone()["settings_revision"]
        if expected_updated_at is not None and str(current) != expected_updated_at:
            raise SettingsConflictError("Настройки уже изменились в другом окне.")
        current_selections = {
            (row["excursion_key"], row["mode"])
            for row in connection.execute(
                "SELECT excursion_key, mode FROM subscriptions WHERE chat_id = ?", (chat_key,)
            )
        }
        if current_selections == parsed:
            saved = {f"{excursion_key}|{mode}" for excursion_key, mode in parsed}
            return (saved, str(current)) if return_revision else saved
        connection.execute(
            "UPDATE users SET updated_at = ?, settings_revision = settings_revision + 1 WHERE chat_id = ?",
            (now, chat_key),
        )
        connection.execute("DELETE FROM subscriptions WHERE chat_id = ?", (chat_key,))
        connection.executemany(
            "INSERT INTO subscriptions(chat_id, excursion_key, mode, created_at) VALUES (?, ?, ?, ?)",
            [(chat_key, excursion_key, mode, now) for excursion_key, mode in sorted(parsed)],
        )
        revision = str(connection.execute(
            "SELECT settings_revision FROM users WHERE chat_id = ?", (chat_key,)
        ).fetchone()["settings_revision"])
    saved = {f"{excursion_key}|{mode}" for excursion_key, mode in parsed}
    return (saved, revision) if return_revision else saved


def save_user_settings(
    database_path: Path,
    chat_id: str | int,
    selections: set[str],
    expected_revision: str,
) -> tuple[set[str], str]:
    result = set_subscriptions(database_path, chat_id, selections, expected_revision, True)
    return result


def toggle_subscription(database_path: Path, chat_id: str | int, selection: str) -> set[str]:
    excursion_key, separator, mode = selection.rpartition("|")
    if not separator or not excursion_key or mode not in ("group", "individual"):
        raise ValueError(f"Invalid subscription key: {selection}")
    chat_key = str(chat_id)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            "INSERT OR IGNORE INTO users(chat_id, created_at, updated_at) VALUES (?, ?, ?)",
            (chat_key, now, now),
        )
        connection.execute(
            "UPDATE users SET updated_at = ?, settings_revision = settings_revision + 1 WHERE chat_id = ?",
            (now, chat_key),
        )
        current = connection.execute(
            """SELECT 1 FROM subscriptions
            WHERE chat_id = ? AND excursion_key = ? AND mode = ?""",
            (chat_key, excursion_key, mode),
        ).fetchone()
        if current:
            connection.execute(
                "DELETE FROM subscriptions WHERE chat_id = ? AND excursion_key = ? AND mode = ?",
                (chat_key, excursion_key, mode),
            )
        else:
            connection.execute(
                """INSERT INTO subscriptions(chat_id, excursion_key, mode, created_at)
                VALUES (?, ?, ?, ?)""",
                (chat_key, excursion_key, mode, now),
            )
        rows = connection.execute(
            "SELECT excursion_key, mode FROM subscriptions WHERE chat_id = ?",
            (chat_key,),
        ).fetchall()
    return {f"{row['excursion_key']}|{row['mode']}" for row in rows}


def get_statuses(database_path: Path) -> dict:
    with _connection(database_path) as connection:
        rows = connection.execute(
            "SELECT excursion_key, mode, payload_json FROM statuses"
        ).fetchall()
    return {
        f"{row['excursion_key']}|{row['mode']}": json.loads(row["payload_json"])
        for row in rows
    }


def save_statuses(database_path: Path, statuses: dict) -> None:
    with _connection(database_path) as connection, _transaction(connection):
        for status_key, payload in statuses.items():
            excursion_key, separator, mode = str(status_key).rpartition("|")
            if not separator or not excursion_key or mode not in ("group", "individual"):
                continue
            if not isinstance(payload, dict):
                continue
            connection.execute(
                """INSERT INTO statuses(excursion_key, mode, payload_json, checked_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(excursion_key, mode) DO UPDATE SET
                    payload_json = excluded.payload_json,
                    checked_at = excluded.checked_at""",
                (
                    excursion_key,
                    mode,
                    json.dumps(payload, ensure_ascii=False),
                    str(payload.get("checked_at", "")),
                ),
            )


def save_status_and_enqueue(
    database_path: Path,
    status_key: str,
    payload: dict,
    event_id: str | None,
    changed_keys: set[str],
    message_factory,
    error_event_id: str | None = None,
    error_message_factory=None,
    admin_messages: dict[str, dict] | None = None,
) -> None:
    excursion_key, separator, mode = str(status_key).rpartition("|")
    if not separator or not excursion_key or mode not in ("group", "individual"):
        raise ValueError(f"Invalid status key: {status_key}")
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """INSERT INTO statuses(excursion_key, mode, payload_json, checked_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(excursion_key, mode) DO UPDATE SET
                payload_json = excluded.payload_json,
                checked_at = excluded.checked_at""",
            (excursion_key, mode, json.dumps(payload, ensure_ascii=False), str(payload.get("checked_at", ""))),
        )
        if not event_id and not error_event_id:
            return
        parsed_keys = []
        for selection in changed_keys:
            key, key_separator, key_mode = selection.rpartition("|")
            if key_separator and key and key_mode in ("group", "individual"):
                parsed_keys.append((key, key_mode))
        if not parsed_keys:
            if error_event_id and admin_messages:
                _enqueue_messages(connection, error_event_id, admin_messages)
            return
        subscribers: dict[str, set[str]] = {}
        opted_in_subscribers: dict[str, set[str]] = {}
        for offset in range(0, len(parsed_keys), 300):
            chunk = parsed_keys[offset:offset + 300]
            conditions = " OR ".join("(excursion_key = ? AND mode = ?)" for _ in chunk)
            parameters = [value for pair in chunk for value in pair]
            rows = connection.execute(
                f"""SELECT subscriptions.chat_id, subscriptions.excursion_key, subscriptions.mode,
                    users.monitoring_error_notifications
                    FROM subscriptions JOIN users USING (chat_id) WHERE {conditions}""",
                parameters,
            ).fetchall()
            for row in rows:
                selection = f"{row['excursion_key']}|{row['mode']}"
                subscribers.setdefault(row["chat_id"], set()).add(selection)
                if row["monitoring_error_notifications"]:
                    opted_in_subscribers.setdefault(row["chat_id"], set()).add(selection)
        for chat_id, selections in subscribers.items():
            if event_id:
                message = message_factory(chat_id, selections)
                _enqueue_messages(connection, event_id, {chat_id: message}, status_key, str(payload.get("checked_at", "")))
        if error_event_id:
            if error_message_factory:
                for chat_id, selections in opted_in_subscribers.items():
                    if admin_messages and chat_id in admin_messages:
                        continue
                    message = error_message_factory(chat_id, selections)
                    _enqueue_messages(connection, error_event_id, {chat_id: message}, status_key)
            if admin_messages:
                _enqueue_messages(connection, error_event_id, admin_messages)


def _enqueue_messages(
    connection: sqlite3.Connection,
    event_id: str,
    messages: dict[str, dict],
    status_key: str = "",
    status_checked_at: str = "",
) -> None:
    created_at = datetime.now(timezone.utc).isoformat()
    for chat_id, message in messages.items():
        connection.execute(
            """INSERT OR IGNORE INTO notification_outbox
            (event_id, chat_id, payload_json, created_at, status_key, status_checked_at)
            VALUES (?, ?, ?, ?, ?, ?)""",
            (event_id, str(chat_id), json.dumps(message, ensure_ascii=False), created_at, status_key, status_checked_at),
        )


def claim_notification(database_path: Path, now: float, lease_seconds: int = 60) -> dict | None:
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """UPDATE notification_outbox SET state = 'sent', lease_until = 0,
                last_error = 'Отменено: подписка отключена или событие устарело.'
            WHERE state IN ('pending', 'processing') AND status_key != ''
            AND NOT EXISTS (
                SELECT 1 FROM statuses JOIN subscriptions
                ON subscriptions.excursion_key = statuses.excursion_key
                AND subscriptions.mode = statuses.mode
                WHERE statuses.excursion_key || '|' || statuses.mode = notification_outbox.status_key
                AND (notification_outbox.status_checked_at = ''
                    OR statuses.checked_at = notification_outbox.status_checked_at)
                AND subscriptions.chat_id = notification_outbox.chat_id
            )"""
        )
        row = connection.execute(
            """SELECT notification_outbox.id, notification_outbox.chat_id,
                notification_outbox.payload_json, notification_outbox.attempts
            FROM notification_outbox
            WHERE ((state = 'pending' AND available_at <= ?)
                OR (state = 'processing' AND lease_until <= ?))
                AND (status_key = '' OR EXISTS (
                    SELECT 1 FROM statuses JOIN subscriptions
                    ON subscriptions.excursion_key = statuses.excursion_key
                    AND subscriptions.mode = statuses.mode
                    WHERE statuses.excursion_key || '|' || statuses.mode = notification_outbox.status_key
                    AND (notification_outbox.status_checked_at = ''
                        OR statuses.checked_at = notification_outbox.status_checked_at)
                    AND subscriptions.chat_id = notification_outbox.chat_id
                ))
            ORDER BY id LIMIT 1""",
            (now, now),
        ).fetchone()
        if row is None:
            return None
        connection.execute(
            """UPDATE notification_outbox SET state = 'processing', attempts = attempts + 1,
                lease_until = ? WHERE id = ?""",
            (now + lease_seconds, row["id"]),
        )
        return {
            "id": row["id"],
            "chat_id": row["chat_id"],
            "payload": json.loads(row["payload_json"]),
            "attempts": row["attempts"] + 1,
        }


def finish_notification(database_path: Path, notification_id: int) -> None:
    sent_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """UPDATE notification_outbox SET state = 'sent', sent_at = ?, lease_until = 0,
                last_error = '' WHERE id = ?""",
            (sent_at, notification_id),
        )


def retry_notification(
    database_path: Path,
    notification_id: int,
    attempts: int,
    error: str,
    retry_after: float | None = None,
) -> None:
    import random

    delay = min(3600, 5 * (2 ** min(max(attempts - 1, 0), 9)))
    delay = max(retry_after or 0, random.uniform(delay * 0.75, delay * 1.25))
    available_at = datetime.now(timezone.utc).timestamp() + delay
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """UPDATE notification_outbox SET state = 'pending', available_at = ?, lease_until = 0,
                last_error = ? WHERE id = ?""",
            (available_at, error[:1000], notification_id),
        )
        if retry_after:
            connection.execute(
                """UPDATE notification_outbox SET available_at = MAX(available_at, ?)
                WHERE chat_id = (SELECT chat_id FROM notification_outbox WHERE id = ?)
                AND state = 'pending' AND id != ?""",
                (available_at, notification_id, notification_id),
            )


def is_update_processed(database_path: Path, update_id: int) -> bool:
    with _connection(database_path) as connection:
        return connection.execute(
            "SELECT 1 FROM processed_updates WHERE update_id = ?", (update_id,)
        ).fetchone() is not None


def mark_update_processed(database_path: Path, update_id: int) -> None:
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            "INSERT OR IGNORE INTO processed_updates(update_id, processed_at) VALUES (?, ?)",
            (update_id, datetime.now(timezone.utc).isoformat(timespec="seconds")),
        )
