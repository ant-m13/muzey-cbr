"""SQLite storage for bot subscribers and booking status snapshots."""

from __future__ import annotations

import json
import shutil
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterator


SCHEMA_VERSION = "10"
AVAILABILITY_TTL = 30 * 60
INCIDENT_TTL = 6 * 60 * 60
AVAILABILITY_HISTORY_MAX_PAGE_SIZE = 100
AVAILABILITY_HISTORY_MAX_OFFSET = 1_000_000
OUTBOX_VALIDATION_BATCH_SIZE = 100
OUTDATED_NOTIFICATION_STATUS_SQL = """NOT EXISTS (
    SELECT 1 FROM statuses
    WHERE notification_outbox.status_key || '' = excursion_key || '|' || mode
        AND CASE WHEN notification_outbox.kind IN (
            'availability', 'admin_availability', 'admin_channel_availability'
        )
            THEN CAST(json_extract(payload_json, '$.availability_version') AS TEXT) = notification_outbox.version
            ELSE json_extract(payload_json, '$.state') IN ('error', 'unknown')
                AND json_extract(payload_json, '$.incident_version') = notification_outbox.version
        END
)"""
OUTDATED_NOTIFICATION_CANCELLATION_CONDITION_SQL = f"""state IN ('pending', 'processing') AND (
        (expires_at <= ? AND kind != 'availability_digest') OR kind = 'admin_availability'
        OR (kind != 'availability_digest' AND {OUTDATED_NOTIFICATION_STATUS_SQL})
        OR (kind != 'availability_digest'
            AND kind NOT IN ('admin_error', 'admin_availability', 'admin_channel_availability')
            AND NOT EXISTS (
            SELECT 1 FROM notification_subscriptions links JOIN subscriptions USING (excursion_key, mode)
            JOIN users USING (chat_id)
            WHERE links.notification_id = notification_outbox.id
                AND subscriptions.chat_id = notification_outbox.chat_id
                AND (notification_outbox.kind != 'user_error' OR users.monitoring_error_notifications = 1)
        )) OR (kind = 'admin_availability' AND NOT EXISTS (
            SELECT 1 FROM admin_notification_preferences
            WHERE chat_id = notification_outbox.chat_id AND all_excursions = 1
        ) AND NOT EXISTS (
            SELECT 1 FROM notification_subscriptions links JOIN subscriptions USING (excursion_key, mode)
            JOIN users USING (chat_id)
            WHERE links.notification_id = notification_outbox.id
                AND subscriptions.chat_id = notification_outbox.chat_id
        ))
    )"""
OUTDATED_NOTIFICATION_CANCELLATION_SQL = f"""UPDATE notification_outbox
    SET state = 'cancelled', lease_until = 0, awaiting_refresh = 0,
        finished_at = ?, last_error = 'Подписка отключена, событие устарело или истёк срок актуальности.'
    WHERE {OUTDATED_NOTIFICATION_CANCELLATION_CONDITION_SQL}"""
OUTDATED_NOTIFICATION_CANCELLATION_BY_ID_SQL = f"""UPDATE notification_outbox
    SET state = 'cancelled', lease_until = 0, awaiting_refresh = 0,
        finished_at = ?, last_error = 'Подписка отключена, событие устарело или истёк срок актуальности.'
    WHERE id = ? AND {OUTDATED_NOTIFICATION_CANCELLATION_CONDITION_SQL}"""
OUTBOX_VALIDATION_BATCH_SELECT_SQL = f"""SELECT id FROM notification_outbox
    WHERE state IN ('pending', 'processing') AND id > ? ORDER BY id LIMIT {OUTBOX_VALIDATION_BATCH_SIZE}"""


class DatabaseIntegrityError(RuntimeError):
    """A complete backup was readable, but SQLite reported damaged contents."""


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
    notification_routes: dict[str, set[str]] | None = None,
) -> dict | None:
    database_path.parent.mkdir(parents=True, exist_ok=True)
    legacy_state = None
    with _connection(database_path) as connection:
        has_metadata = connection.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'metadata'").fetchone()
        version_row = connection.execute("SELECT value FROM metadata WHERE key = 'schema_version'").fetchone() if has_metadata else None
        try:
            version = int(version_row[0]) if version_row else 0
        except ValueError as error:
            raise RuntimeError(f"Некорректная версия схемы SQLite: {version_row[0]}") from error
        if version < 0 or version > int(SCHEMA_VERSION):
            raise RuntimeError(f"Неподдерживаемая версия SQLite: {version}")
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute("CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        # Older releases could record v1 after creating v3 tables. Reconcile each
        # additive migration inside one transaction before advancing its version.
        with _transaction(connection):
            for target in range(version + 1, int(SCHEMA_VERSION) + 1):
                _migrate(connection, target)
                connection.execute(
                    "INSERT INTO metadata VALUES ('schema_version', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value", (str(target),)
                )
        connection.execute(
            """CREATE TRIGGER IF NOT EXISTS users_assign_profile_revision
            AFTER INSERT ON users
            WHEN NEW.settings_revision = 1
            BEGIN
                UPDATE users
                SET settings_revision = (random() & 2305843009213693951) + 2305843009213693952
                WHERE chat_id = NEW.chat_id;
            END"""
        )
        _recover_legacy_notifications(connection, notification_routes or {})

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
                    raise RuntimeError(f"Не удалось прочитать старый файл состояния {legacy_state_path}: {error}") from error
                if not isinstance(legacy_state, dict):
                    raise RuntimeError(f"Старый файл состояния {legacy_state_path} должен содержать JSON-объект.")
            migration_result = _import_legacy_state(connection, legacy_state, default_subscriptions)

    if migration_result is not None and legacy_state is not None:
        backup_path = legacy_state_path.with_name(
            f"{legacy_state_path.name}.pre-sqlite-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
        )
        shutil.copy2(legacy_state_path, backup_path)
        legacy_state_path.unlink(missing_ok=True)
        migration_result["backup_path"] = str(backup_path)
    return migration_result


def _add_column(connection: sqlite3.Connection, table: str, column: str, definition: str) -> None:
    if column not in {row['name'] for row in connection.execute(f"PRAGMA table_info({table})")}:
        connection.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def _migrate(connection: sqlite3.Connection, version: int) -> None:
    if version == 1:
        connection.execute(
            """CREATE TABLE IF NOT EXISTS users (
                chat_id TEXT PRIMARY KEY,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                monitoring_error_notifications INTEGER NOT NULL DEFAULT 0
            )"""
        )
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
    elif version == 2:
        _add_column(connection, "users", "monitoring_error_notifications", "INTEGER NOT NULL DEFAULT 0")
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
    elif version == 3:
        _add_column(connection, "users", "settings_revision", "INTEGER NOT NULL DEFAULT 1")
        _add_column(connection, "notification_outbox", "status_key", "TEXT NOT NULL DEFAULT ''")
        _add_column(connection, "notification_outbox", "status_checked_at", "TEXT NOT NULL DEFAULT ''")
        connection.execute(
            "CREATE INDEX IF NOT EXISTS notification_outbox_ready "
            "ON notification_outbox(state, available_at, lease_until, id)"
        )
        connection.execute(
            "CREATE TABLE IF NOT EXISTS processed_updates (update_id INTEGER PRIMARY KEY, processed_at TEXT NOT NULL)"
        )

    elif version == 4:
        connection.execute("DROP INDEX IF EXISTS notification_outbox_ready")
        connection.execute("ALTER TABLE notification_outbox RENAME TO old_outbox")
        connection.execute("""CREATE TABLE notification_outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL, chat_id TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            state TEXT NOT NULL DEFAULT 'pending'
                CHECK(state IN ('pending', 'processing', 'sent', 'cancelled', 'failed')),
            attempts INTEGER NOT NULL DEFAULT 0, available_at REAL NOT NULL DEFAULT 0,
            lease_until REAL NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL, sent_at TEXT NOT NULL DEFAULT '',
            status_key TEXT NOT NULL DEFAULT '', status_checked_at TEXT NOT NULL DEFAULT '',
            kind TEXT NOT NULL DEFAULT 'legacy', version TEXT NOT NULL DEFAULT '',
            expires_at REAL NOT NULL DEFAULT 0, finished_at TEXT NOT NULL DEFAULT '',
            UNIQUE(event_id, chat_id))""")
        columns = [row['name'] for row in connection.execute("PRAGMA table_info(old_outbox)")]
        fields = ', '.join(columns)
        connection.execute(f"INSERT INTO notification_outbox ({fields}) SELECT {fields} FROM old_outbox")
        connection.execute("DROP TABLE old_outbox")
        connection.execute("""UPDATE notification_outbox SET
            state = CASE WHEN sent_at = '' THEN 'cancelled' ELSE 'sent' END,
            finished_at = CASE WHEN sent_at = '' THEN created_at ELSE sent_at END
            WHERE state = 'sent'""")
        connection.execute("CREATE INDEX notification_outbox_ready ON notification_outbox(state, available_at, lease_until, id)")
        connection.execute("""CREATE TABLE notification_subscriptions (
            notification_id INTEGER NOT NULL REFERENCES notification_outbox(id) ON DELETE CASCADE,
            excursion_key TEXT NOT NULL, mode TEXT NOT NULL,
            PRIMARY KEY(notification_id, excursion_key, mode))""")
        connection.execute("CREATE TABLE chat_cooldowns (chat_id TEXT PRIMARY KEY, until_epoch REAL NOT NULL)")
        connection.execute("CREATE UNIQUE INDEX statuses_by_status_key ON statuses(excursion_key || '|' || mode)")
    elif version == 5:
        _add_column(connection, "users", "status_layout", "TEXT NOT NULL DEFAULT ''")
    elif version == 6:
        connection.execute(
            """CREATE TABLE admin_notification_preferences (
                chat_id TEXT PRIMARY KEY,
                all_excursions INTEGER NOT NULL CHECK (all_excursions IN (0, 1)),
                updated_at TEXT NOT NULL
            )"""
        )
    elif version == 7:
        connection.execute(
            """CREATE TABLE availability_history (
                event_id TEXT PRIMARY KEY,
                detected_at TEXT NOT NULL,
                status_key TEXT NOT NULL,
                mode TEXT NOT NULL CHECK (mode IN ('group', 'individual')),
                record_type TEXT NOT NULL CHECK (record_type IN ('initial', 'change')),
                previous_state TEXT CHECK (previous_state IS NULL OR previous_state IN ('available', 'none')),
                previous_slots_json TEXT,
                new_state TEXT NOT NULL CHECK (new_state IN ('available', 'none')),
                new_slots_json TEXT NOT NULL,
                search_text TEXT NOT NULL,
                CHECK (
                    (record_type = 'initial' AND previous_state IS NULL AND previous_slots_json IS NULL)
                    OR (record_type = 'change' AND previous_state IS NOT NULL AND previous_slots_json IS NOT NULL)
                )
            )"""
        )
        connection.execute(
            "CREATE INDEX availability_history_recent ON availability_history(detected_at DESC, event_id DESC)"
        )
        connection.execute(
            "CREATE INDEX availability_history_by_status ON availability_history(status_key, detected_at DESC)"
        )
        connection.execute(
            """CREATE TABLE availability_history_associations (
                event_id TEXT NOT NULL REFERENCES availability_history(event_id) ON DELETE CASCADE,
                city_code TEXT NOT NULL,
                city_name TEXT NOT NULL,
                city_tag TEXT NOT NULL,
                city_name_search TEXT NOT NULL,
                city_tag_search TEXT NOT NULL,
                excursion_key TEXT NOT NULL,
                excursion_name TEXT NOT NULL,
                excursion_name_search TEXT NOT NULL,
                description_url TEXT NOT NULL,
                booking_url TEXT NOT NULL,
                PRIMARY KEY (event_id, city_code, excursion_key)
            )"""
        )
        connection.execute(
            "CREATE INDEX availability_history_city_code ON availability_history_associations(city_code, event_id)"
        )
        connection.execute(
            "CREATE INDEX availability_history_city_name ON availability_history_associations(city_name_search, event_id)"
        )
        connection.execute(
            "CREATE INDEX availability_history_city_tag ON availability_history_associations(city_tag_search, event_id)"
        )
    elif version == 8:
        _add_column(
            connection,
            "notification_outbox",
            "awaiting_refresh",
            "INTEGER NOT NULL DEFAULT 0 CHECK (awaiting_refresh IN (0, 1))",
        )
    elif version == 9:
        _add_column(
            connection,
            "users",
            "availability_notification_mode",
            "TEXT NOT NULL DEFAULT 'all_changes' CHECK (availability_notification_mode IN ('all_changes', 'increases_only'))",
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS notification_digests (
                digest_id TEXT PRIMARY KEY,
                chat_id TEXT NOT NULL,
                is_channel INTEGER NOT NULL CHECK (is_channel IN (0, 1)),
                first_event_epoch REAL NOT NULL,
                last_event_epoch REAL NOT NULL,
                due_at REAL NOT NULL,
                state TEXT NOT NULL CHECK (state IN ('collecting', 'queued', 'processing', 'sent', 'cancelled', 'failed')),
                created_at TEXT NOT NULL,
                finished_at TEXT NOT NULL DEFAULT '',
                telegram_message_id INTEGER,
                current_page INTEGER NOT NULL DEFAULT 0,
                pages_json TEXT NOT NULL DEFAULT '[]',
                delivered_parts INTEGER NOT NULL DEFAULT 0
            )"""
        )
        connection.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS notification_digests_collecting_recipient "
            "ON notification_digests(chat_id) WHERE state = 'collecting'"
        )
        connection.execute(
            "CREATE INDEX IF NOT EXISTS notification_digests_terminal ON notification_digests(state, finished_at)"
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS notification_digest_events (
                digest_id TEXT NOT NULL REFERENCES notification_digests(digest_id) ON DELETE CASCADE,
                event_id TEXT NOT NULL,
                recipient_id TEXT NOT NULL,
                status_key TEXT NOT NULL,
                version TEXT NOT NULL,
                detected_epoch REAL NOT NULL,
                expires_at REAL NOT NULL,
                previous_state TEXT CHECK (previous_state IS NULL OR previous_state IN ('available', 'none')),
                previous_slots_json TEXT,
                new_state TEXT NOT NULL CHECK (new_state IN ('available', 'none')),
                new_slots_json TEXT NOT NULL,
                selections_json TEXT NOT NULL,
                PRIMARY KEY (digest_id, event_id)
            )"""
        )
        connection.execute(
            "CREATE INDEX IF NOT EXISTS notification_digest_events_order "
            "ON notification_digest_events(digest_id, detected_epoch, event_id)"
        )
        connection.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS notification_digest_events_recipient_event "
            "ON notification_digest_events(recipient_id, event_id)"
        )
        _add_column(connection, "notification_outbox", "digest_id", "TEXT NOT NULL DEFAULT ''")
        connection.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS notification_outbox_digest "
            "ON notification_outbox(digest_id) WHERE digest_id != ''"
        )
    elif version == 10:
        _add_column(
            connection,
            "users",
            "notify_on_closed_availability",
            "INTEGER NOT NULL DEFAULT 1 CHECK (notify_on_closed_availability IN (0, 1))",
        )


def _availability_snapshot(payload: dict | None) -> dict | None:
    if not isinstance(payload, dict):
        return None
    availability = payload.get('last_availability')
    if not isinstance(availability, dict):
        availability = payload
    state = availability.get('state')
    if state not in ('available', 'none'):
        return None
    slots = availability.get('slots', [])
    if not isinstance(slots, list):
        return None
    return {'state': state, 'slots': slots}


def _record_availability_history(
    connection: sqlite3.Connection,
    event_id: str,
    status_key: str,
    mode: str,
    previous_payload: dict,
    payload: dict,
    associations: list[dict],
) -> None:
    previous = _availability_snapshot(previous_payload)
    current = _availability_snapshot(payload)
    if current is None or current == previous:
        return

    try:
        detected_epoch = float(payload.get('checked_epoch', time.time()))
        detected_at = datetime.fromtimestamp(detected_epoch, timezone.utc).isoformat(timespec='microseconds')
    except (OverflowError, OSError, TypeError, ValueError):
        detected_at = datetime.now(timezone.utc).isoformat(timespec='seconds')

    mode_search_text = 'групповая запись' if mode == 'group' else 'индивидуальная запись'
    search_parts = [status_key, mode, mode_search_text]
    for association in associations:
        search_parts.extend((
            str(association.get('city_code') or ''),
            str(association.get('city_name') or ''),
            str(association.get('city_tag') or ''),
            str(association.get('excursion_key') or ''),
            str(association.get('excursion_name') or ''),
            str(association.get('description_url') or ''),
            str(association.get('booking_url') or ''),
        ))
    search_text = ' '.join(value for value in search_parts if value).casefold()
    cursor = connection.execute(
        """INSERT OR IGNORE INTO availability_history
        (event_id, detected_at, status_key, mode, record_type, previous_state,
         previous_slots_json, new_state, new_slots_json, search_text)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (event_id, detected_at, status_key, mode, 'initial' if previous is None else 'change',
         previous.get('state') if previous else None,
         json.dumps(previous['slots'], ensure_ascii=False) if previous else None,
         current['state'], json.dumps(current['slots'], ensure_ascii=False), search_text),
    )
    if not cursor.rowcount:
        return

    for association in associations:
        city_name = str(association.get('city_name') or '')
        city_tag = str(association.get('city_tag') or '')
        excursion_name = str(association.get('excursion_name') or '')
        connection.execute(
            """INSERT INTO availability_history_associations
            (event_id, city_code, city_name, city_tag, city_name_search, city_tag_search,
             excursion_key, excursion_name, excursion_name_search, description_url, booking_url)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (event_id, str(association.get('city_code') or ''), city_name, city_tag,
             city_name.casefold(), city_tag.casefold(), str(association.get('excursion_key') or ''),
             excursion_name, excursion_name.casefold(), str(association.get('description_url') or ''),
             str(association.get('booking_url') or '')),
        )


def _recover_legacy_notifications(connection: sqlite3.Connection, routes: dict[str, set[str]]) -> None:
    with _transaction(connection):
        for row in connection.execute("SELECT * FROM notification_outbox WHERE kind = 'legacy' AND state IN ('pending', 'processing')").fetchall():
            key, _, mode = row['status_key'].rpartition('|')
            status = connection.execute("SELECT payload_json, checked_at FROM statuses WHERE excursion_key = ? AND mode = ?", (key, mode)).fetchone()
            selections = routes.get(row['status_key'], set())
            if not selections or not status or not row['status_checked_at'] or row['status_checked_at'] != status['checked_at']:
                connection.execute("UPDATE notification_outbox SET state = 'cancelled', finished_at = ?, last_error = ? WHERE id = ?",
                                   (datetime.now(timezone.utc).isoformat(), 'Миграция: актуальность старого события не подтверждена.', row['id']))
                continue
            payload = json.loads(status['payload_json'])
            version = payload.get('availability_version', 'legacy')
            payload['availability_version'] = version
            connection.execute("UPDATE statuses SET payload_json = ? WHERE excursion_key = ? AND mode = ?", (json.dumps(payload, ensure_ascii=False), key, mode))
            created_epoch = datetime.fromisoformat(row['created_at']).timestamp()
            connection.execute("UPDATE notification_outbox SET kind = 'availability', version = ?, expires_at = ?, state = 'pending', lease_until = 0 WHERE id = ?", (str(version), created_epoch + AVAILABILITY_TTL, row['id']))
            connection.executemany("INSERT OR IGNORE INTO notification_subscriptions VALUES (?, ?, ?)",
                                   [(row['id'], *selection.rsplit('|', 1)) for selection in selections])


def _import_legacy_state(
    connection: sqlite3.Connection,
    legacy_state: dict | None,
    default_subscriptions: list[str],
) -> dict | None:
    legacy_state = legacy_state or {}
    subscribers = legacy_state.get("subscribers", {})
    if not isinstance(subscribers, dict):
        raise ValueError('Некорректное поле subscribers: ожидается объект.')
    for chat_id, selections in subscribers.items():
        if not isinstance(selections, list) or any(not isinstance(value, str) for value in selections):
            raise ValueError(f'Некорректное поле subscribers.{chat_id}: ожидается список строк.')
        for index, selection in enumerate(selections):
            excursion_key, separator, mode = selection.rpartition("|")
            if not separator or not excursion_key or mode not in ("group", "individual"):
                raise ValueError(f'Некорректное поле subscribers.{chat_id}[{index}]: неверный ключ подписки.')
    legacy_statuses = legacy_state.get('statuses', {})
    if not isinstance(legacy_statuses, dict):
        raise ValueError('Некорректное поле statuses: ожидается объект.')
    for key, value in legacy_statuses.items():
        if not isinstance(value, dict):
            raise ValueError(f'Некорректное поле statuses.{key}: ожидается объект.')
        excursion_key, separator, mode = str(key).rpartition("|")
        if not separator or not excursion_key or mode not in ("group", "individual"):
            raise ValueError(f'Некорректное поле statuses.{key}: неверный ключ статуса.')
        for availability_name, availability in (("", value), (".last_availability", value.get("last_availability"))):
            if availability is None:
                continue
            if not isinstance(availability, dict):
                raise ValueError(f'Некорректное поле statuses.{key}{availability_name}: ожидается объект.')
            if availability.get("state") == "available":
                slots = availability.get("slots")
                if not isinstance(slots, list):
                    raise ValueError(f'Некорректное поле statuses.{key}{availability_name}.slots: ожидается список.')
                for index, slot in enumerate(slots):
                    if not isinstance(slot, dict) or not all(field in slot for field in ("date", "time", "seats")):
                        raise ValueError(
                            f'Некорректное поле statuses.{key}{availability_name}.slots[{index}]: '
                            'не хватает date, time или seats.'
                        )
                    if not isinstance(slot["date"], str) or not isinstance(slot["time"], str):
                        raise ValueError(
                            f'Некорректное поле statuses.{key}{availability_name}.slots[{index}]: '
                            'date и time должны быть строками.'
                        )
                    try:
                        datetime.strptime(f'{slot["date"]} {slot["time"]}', '%d.%m.%Y %H:%M')
                    except (TypeError, ValueError) as error:
                        raise ValueError(
                            f'Некорректное поле statuses.{key}{availability_name}.slots[{index}].date/time.'
                        ) from error
                    seats = slot["seats"]
                    if isinstance(seats, bool) or not isinstance(seats, int) or seats <= 0:
                        raise ValueError(
                            f'Некорректное поле statuses.{key}{availability_name}.slots[{index}].seats.'
                        )
    if 'chat_id' in legacy_state and legacy_state['chat_id'] is not None:
        if isinstance(legacy_state['chat_id'], bool) or not isinstance(legacy_state['chat_id'], (str, int)):
            raise ValueError('Некорректное поле chat_id: ожидается строка или целое число.')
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
            for selection in selections:
                excursion_key, separator, mode = str(selection).rpartition("|")
                cursor = connection.execute(
                    """INSERT OR IGNORE INTO subscriptions(chat_id, excursion_key, mode, created_at)
                    VALUES (?, ?, ?, ?)""",
                    (chat_key, excursion_key, mode, now),
                )
                imported_subscriptions += cursor.rowcount

        for status_key, payload in legacy_statuses.items():
            excursion_key, separator, mode = str(status_key).rpartition("|")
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


def get_user_settings_snapshot(
    database_path: Path,
    chat_id: str | int,
) -> tuple[set[str], str, str, str, bool]:
    with _connection(database_path) as connection, _read_transaction(connection):
        row = connection.execute(
            "SELECT settings_revision, status_layout, availability_notification_mode, "
            "notify_on_closed_availability "
            "FROM users WHERE chat_id = ?",
            (str(chat_id),),
        ).fetchone()
        selections = connection.execute(
            "SELECT excursion_key, mode FROM subscriptions WHERE chat_id = ?", (str(chat_id),)
        ).fetchall()
    version = str(row["settings_revision"]) if row else ""
    layout = str(row["status_layout"]) if row else ""
    notification_mode = str(row["availability_notification_mode"]) if row else "all_changes"
    notify_on_closed = bool(row["notify_on_closed_availability"]) if row else True
    return (
        {f"{item['excursion_key']}|{item['mode']}" for item in selections},
        version,
        layout,
        notification_mode,
        notify_on_closed,
    )


def get_user_settings(database_path: Path, chat_id: str | int) -> tuple[set[str], str, str]:
    selections, version, layout, _, _ = get_user_settings_snapshot(database_path, chat_id)
    return selections, version, layout


def get_user_status_layout(database_path: Path, chat_id: str | int) -> str:
    with _connection(database_path) as connection:
        row = connection.execute(
            "SELECT status_layout FROM users WHERE chat_id = ?", (str(chat_id),)
        ).fetchone()
    return str(row["status_layout"]) if row else ""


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


def get_subscription_statistics(database_path: Path, valid_subscriptions: set[str] | None = None) -> dict:
    with _connection(database_path) as connection, _read_transaction(connection):
        rows = connection.execute(
            "SELECT chat_id, excursion_key, mode FROM subscriptions"
        ).fetchall()
    active_users = set()
    paused_users = set()
    by_excursion_mode = {}
    active_count = 0
    paused_count = 0
    for row in rows:
        if valid_subscriptions is None or f"{row['excursion_key']}|{row['mode']}" in valid_subscriptions:
            active_users.add(row['chat_id'])
            active_count += 1
            key = (row['excursion_key'], row['mode'])
            by_excursion_mode[key] = by_excursion_mode.get(key, 0) + 1
        else:
            paused_users.add(row['chat_id'])
            paused_count += 1
    return {
        "active_users": len(active_users),
        "subscription_count": active_count,
        "paused_users": len(paused_users),
        "paused_subscription_count": paused_count,
        "selected_users": len({row['chat_id'] for row in rows}),
        "saved_subscription_count": len(rows),
        "by_excursion_mode": by_excursion_mode,
    }


def ensure_user(database_path: Path, chat_id: str | int) -> None:
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """INSERT INTO users(chat_id, created_at, updated_at) VALUES (?, ?, ?)
            ON CONFLICT(chat_id) DO NOTHING""",
            (str(chat_id), now, now),
        )


def delete_user_data(database_path: Path, chat_id: str | int) -> bool:
    chat_key = str(chat_id)
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute("DELETE FROM notification_outbox WHERE chat_id = ?", (chat_key,))
        connection.execute("DELETE FROM notification_digests WHERE chat_id = ?", (chat_key,))
        connection.execute("DELETE FROM chat_cooldowns WHERE chat_id = ?", (chat_key,))
        connection.execute("DELETE FROM admin_notification_preferences WHERE chat_id = ?", (chat_key,))
        deleted = connection.execute("DELETE FROM users WHERE chat_id = ?", (chat_key,)).rowcount
    return deleted > 0


def get_admin_all_notifications(database_path: Path, chat_id: str | int) -> bool:
    with _connection(database_path) as connection:
        row = connection.execute(
            "SELECT all_excursions FROM admin_notification_preferences WHERE chat_id = ?",
            (str(chat_id),),
        ).fetchone()
    return bool(row["all_excursions"]) if row else False


def set_admin_all_notifications(database_path: Path, chat_id: str | int, enabled: bool) -> bool:
    chat_key = str(chat_id)
    if enabled:
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        with _connection(database_path) as connection, _transaction(connection):
            connection.execute(
                """INSERT INTO admin_notification_preferences(chat_id, all_excursions, updated_at)
                VALUES (?, 1, ?)
                ON CONFLICT(chat_id) DO UPDATE SET all_excursions = 1, updated_at = excluded.updated_at""",
                (chat_key, now),
            )
    else:
        with _connection(database_path) as connection, _transaction(connection):
            connection.execute(
                "DELETE FROM admin_notification_preferences WHERE chat_id = ?",
                (chat_key,),
            )
    return enabled


def get_admin_all_notification_chat_ids(database_path: Path, admin_ids: set[str]) -> set[str]:
    if not admin_ids:
        return set()
    enabled_ids = set()
    admin_id_list = sorted(admin_ids)
    with _connection(database_path) as connection:
        for offset in range(0, len(admin_ids), 500):
            chunk = admin_id_list[offset:offset + 500]
            placeholders = ", ".join("?" for _ in chunk)
            rows = connection.execute(
                f"""SELECT chat_id FROM admin_notification_preferences
                WHERE all_excursions = 1 AND chat_id IN ({placeholders})""",
                chunk,
            ).fetchall()
            enabled_ids.update(row["chat_id"] for row in rows)
    return enabled_ids


def get_monitoring_error_notifications(database_path: Path, chat_id: str | int) -> bool:
    with _connection(database_path) as connection:
        row = connection.execute(
            "SELECT monitoring_error_notifications FROM users WHERE chat_id = ?",
            (str(chat_id),),
        ).fetchone()
    return bool(row["monitoring_error_notifications"]) if row else False


def user_error_notification_is_active(
    database_path: Path,
    notification_id: int,
    chat_id: str | int,
    active_selections: set[str] | None = None,
) -> bool:
    with _connection(database_path) as connection:
        row = connection.execute(
            """SELECT links.excursion_key, links.mode FROM notification_outbox AS notifications
            JOIN users ON users.chat_id = notifications.chat_id
            JOIN notification_subscriptions AS links ON links.notification_id = notifications.id
            JOIN subscriptions ON subscriptions.excursion_key = links.excursion_key
                AND subscriptions.mode = links.mode AND subscriptions.chat_id = notifications.chat_id
            WHERE notifications.id = ? AND notifications.chat_id = ?
                AND notifications.kind = 'user_error'
                AND users.monitoring_error_notifications = 1
            """,
            (notification_id, str(chat_id)),
        ).fetchall()
    if active_selections is None:
        return bool(row)
    return any(f"{item['excursion_key']}|{item['mode']}" in active_selections for item in row)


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
        if not enabled:
            connection.execute(
                """UPDATE notification_outbox SET state = 'cancelled', lease_until = 0,
                    awaiting_refresh = 0, finished_at = ?, last_error = 'Оповещения о сбоях отключены.'
                    WHERE chat_id = ? AND kind = 'user_error' AND state IN ('pending', 'processing')""",
                (now, chat_key),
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
    status_layout: str | None = None,
    return_settings: bool = False,
    available_selections: set[str] | None = None,
    notification_mode: str | None = None,
    notify_on_closed_availability: bool | None = None,
    return_settings_snapshot: bool = False,
) -> (
    set[str]
    | tuple[set[str], str]
    | tuple[set[str], str, str]
    | tuple[set[str], str, str, str]
    | tuple[set[str], str, str, str, bool]
):
    chat_key = str(chat_id)
    now = datetime.now(timezone.utc).isoformat(timespec="microseconds")
    parsed = set()
    for selection in selections:
        excursion_key, separator, mode = selection.rpartition("|")
        if not separator or not excursion_key or mode not in ("group", "individual"):
            raise ValueError(f"Invalid subscription key: {selection}")
        parsed.add((excursion_key, mode))
    if status_layout is not None and status_layout not in ("", "table", "vertical"):
        raise ValueError(f"Invalid status layout: {status_layout}")
    if notification_mode is not None and notification_mode not in ("all_changes", "increases_only"):
        raise ValueError(f"Invalid availability notification mode: {notification_mode}")
    if notify_on_closed_availability is not None and not isinstance(
        notify_on_closed_availability, bool
    ):
        raise ValueError("Invalid closed availability notification preference.")
    available = None
    if available_selections is not None:
        available = set()
        for selection in available_selections:
            excursion_key, separator, mode = selection.rpartition("|")
            if not separator or not excursion_key or mode not in ("group", "individual"):
                raise ValueError(f"Invalid available subscription key: {selection}")
            available.add((excursion_key, mode))

    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            "INSERT OR IGNORE INTO users(chat_id, created_at, updated_at) VALUES (?, ?, ?)",
            (chat_key, now, now),
        )
        current = connection.execute(
            "SELECT settings_revision, status_layout, availability_notification_mode, "
            "notify_on_closed_availability "
            "FROM users WHERE chat_id = ?",
            (chat_key,),
        ).fetchone()
        current_revision = current["settings_revision"]
        if expected_updated_at is not None and str(current_revision) != expected_updated_at:
            raise SettingsConflictError("Настройки уже изменились в другом окне.")
        current_selections = {
            (row["excursion_key"], row["mode"])
            for row in connection.execute(
                "SELECT excursion_key, mode FROM subscriptions WHERE chat_id = ?", (chat_key,)
            )
        }
        if available is not None and not parsed.issubset(available | current_selections):
            raise ValueError("В списке есть экскурсия или тип записи, которых нет в каталоге.")
        layout_changed = status_layout is not None and current["status_layout"] != status_layout
        notification_mode_changed = (
            notification_mode is not None
            and current["availability_notification_mode"] != notification_mode
        )
        notify_on_closed_changed = (
            notify_on_closed_availability is not None
            and bool(current["notify_on_closed_availability"]) != notify_on_closed_availability
        )
        if (
            current_selections == parsed
            and not layout_changed
            and not notification_mode_changed
            and not notify_on_closed_changed
        ):
            saved = {f"{excursion_key}|{mode}" for excursion_key, mode in parsed}
            saved_mode = str(current["availability_notification_mode"])
            if return_settings_snapshot:
                return (
                    saved,
                    str(current_revision),
                    str(current["status_layout"]),
                    saved_mode,
                    bool(current["notify_on_closed_availability"]),
                )
            if return_settings:
                return saved, str(current_revision), str(current["status_layout"])
            return (saved, str(current_revision)) if return_revision else saved
        assignments = ["updated_at = ?", "settings_revision = settings_revision + 1"]
        values: list[str] = [now]
        if status_layout is not None:
            assignments.append("status_layout = ?")
            values.append(status_layout)
        if notification_mode is not None:
            assignments.append("availability_notification_mode = ?")
            values.append(notification_mode)
        if notify_on_closed_availability is not None:
            assignments.append("notify_on_closed_availability = ?")
            values.append(int(notify_on_closed_availability))
        values.append(chat_key)
        connection.execute(
            f"UPDATE users SET {', '.join(assignments)} WHERE chat_id = ?",
            values,
        )
        if current_selections != parsed:
            connection.execute("DELETE FROM subscriptions WHERE chat_id = ?", (chat_key,))
            connection.executemany(
                "INSERT INTO subscriptions(chat_id, excursion_key, mode, created_at) VALUES (?, ?, ?, ?)",
                [(chat_key, excursion_key, mode, now) for excursion_key, mode in sorted(parsed)],
            )
            _cancel_orphaned_user_notifications(connection, chat_key)
            _wake_waiting_notification_refreshes(connection, chat_key)
        revision = str(connection.execute(
            "SELECT settings_revision FROM users WHERE chat_id = ?", (chat_key,)
        ).fetchone()["settings_revision"])
        saved_layout = status_layout if status_layout is not None else str(current["status_layout"])
        saved_mode = notification_mode if notification_mode is not None else str(
            current["availability_notification_mode"]
        )
        saved_notify_on_closed = (
            notify_on_closed_availability
            if notify_on_closed_availability is not None
            else bool(current["notify_on_closed_availability"])
        )
    saved = {f"{excursion_key}|{mode}" for excursion_key, mode in parsed}
    if return_settings_snapshot:
        return saved, revision, saved_layout, saved_mode, saved_notify_on_closed
    if return_settings:
        return saved, revision, saved_layout
    return (saved, revision) if return_revision else saved


def _wake_waiting_notification_refreshes(connection: sqlite3.Connection, chat_key: str) -> None:
    connection.execute(
        """UPDATE notification_outbox SET available_at = ?, lease_until = 0, awaiting_refresh = 0
            WHERE chat_id = ? AND state = 'pending' AND awaiting_refresh = 1""",
        (time.time(), chat_key),
    )


def _cancel_orphaned_user_notifications(connection: sqlite3.Connection, chat_key: str) -> None:
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    connection.execute(
        """UPDATE notification_outbox SET state = 'cancelled', lease_until = 0,
            awaiting_refresh = 0, finished_at = ?, last_error = 'Подписка на изменившийся маршрут отключена.'
            WHERE chat_id = ? AND kind IN ('availability', 'availability_digest', 'user_error')
                AND state IN ('pending', 'processing')
                AND NOT EXISTS (
                    SELECT 1 FROM notification_subscriptions AS links
                    JOIN subscriptions ON subscriptions.excursion_key = links.excursion_key
                        AND subscriptions.mode = links.mode AND subscriptions.chat_id = notification_outbox.chat_id
                    WHERE links.notification_id = notification_outbox.id
                )""",
        (now, chat_key),
    )
    connection.execute(
        """UPDATE notification_digests SET state = 'cancelled', finished_at = ?
            WHERE digest_id IN (
                SELECT digest_id FROM notification_outbox
                WHERE chat_id = ? AND kind = 'availability_digest' AND state = 'cancelled'
                    AND digest_id != ''
            ) AND state IN ('collecting', 'queued', 'processing')""",
        (now, chat_key),
    )


def process_user_update(
    database_path: Path,
    update_id: int,
    chat_id: str | int,
    action: str,
) -> bool:
    """Atomically record a destructive subscription update and apply its data change."""
    if action not in ("stop", "delete"):
        raise ValueError(f"Unsupported user update action: {action}")
    chat_key = str(chat_id)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with _connection(database_path) as connection, _transaction(connection):
        inserted = connection.execute(
            "INSERT OR IGNORE INTO processed_updates(update_id, processed_at) VALUES (?, ?)",
            (update_id, now),
        )
        if inserted.rowcount == 0:
            return False
        if action == "delete":
            connection.execute("DELETE FROM notification_outbox WHERE chat_id = ?", (chat_key,))
            connection.execute("DELETE FROM notification_digests WHERE chat_id = ?", (chat_key,))
            connection.execute("DELETE FROM chat_cooldowns WHERE chat_id = ?", (chat_key,))
            connection.execute("DELETE FROM admin_notification_preferences WHERE chat_id = ?", (chat_key,))
            connection.execute("DELETE FROM users WHERE chat_id = ?", (chat_key,))
        else:
            connection.execute(
                "INSERT OR IGNORE INTO users(chat_id, created_at, updated_at) VALUES (?, ?, ?)",
                (chat_key, now, now),
            )
            removed = connection.execute(
                "DELETE FROM subscriptions WHERE chat_id = ?", (chat_key,)
            ).rowcount
            if removed:
                connection.execute(
                    "UPDATE users SET updated_at = ?, settings_revision = settings_revision + 1 "
                    "WHERE chat_id = ?",
                    (now, chat_key),
                )
            _cancel_orphaned_user_notifications(connection, chat_key)
            _wake_waiting_notification_refreshes(connection, chat_key)
    return True


def save_user_settings(
    database_path: Path,
    chat_id: str | int,
    selections: set[str],
    expected_revision: str,
    status_layout: str | None = None,
    available_selections: set[str] | None = None,
) -> tuple[set[str], str, str]:
    result = set_subscriptions(
        database_path,
        chat_id,
        selections,
        expected_revision,
        status_layout=status_layout,
        return_settings=True,
        available_selections=available_selections,
    )
    return result


def save_user_settings_snapshot(
    database_path: Path,
    chat_id: str | int,
    selections: set[str],
    expected_revision: str,
    status_layout: str,
    notification_mode: str,
    available_selections: set[str] | None = None,
    notify_on_closed_availability: bool | None = None,
) -> tuple[set[str], str, str, str, bool]:
    return set_subscriptions(
        database_path,
        chat_id,
        selections,
        expected_revision,
        status_layout=status_layout,
        available_selections=available_selections,
        notification_mode=notification_mode,
        notify_on_closed_availability=notify_on_closed_availability,
        return_settings_snapshot=True,
    )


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


def get_statuses(database_path: Path, status_keys: set[str] | list[str] | tuple[str, ...] | None = None) -> dict:
    with _connection(database_path) as connection:
        if status_keys is None:
            rows = connection.execute(
                "SELECT excursion_key, mode, payload_json FROM statuses"
            ).fetchall()
        else:
            keys = sorted(set(status_keys))
            rows = []
            for offset in range(0, len(keys), 500):
                batch = keys[offset:offset + 500]
                placeholders = ', '.join('?' for _ in batch)
                rows.extend(connection.execute(
                    f"""SELECT excursion_key, mode, payload_json FROM statuses
                    WHERE excursion_key || '|' || mode IN ({placeholders})""",
                    batch,
                ).fetchall())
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


def _enqueue_availability_digest(
    connection: sqlite3.Connection,
    chat_id: str,
    is_channel: bool,
    event_id: str,
    status_key: str,
    version: str,
    detected_epoch: float,
    previous: dict | None,
    current: dict,
    selections: set[str],
    silence_seconds: int,
    max_window_seconds: int,
) -> None:
    now = time.time()
    duplicate = connection.execute(
        "SELECT 1 FROM notification_digest_events WHERE recipient_id = ? AND event_id = ?",
        (chat_id, event_id),
    ).fetchone()
    if duplicate:
        return
    digest = connection.execute(
        """SELECT digest_id, first_event_epoch, due_at FROM notification_digests
            WHERE chat_id = ? AND state = 'collecting'""",
        (chat_id,),
    ).fetchone()
    if digest and (
        now >= float(digest['due_at'])
        or now >= float(digest['first_event_epoch']) + max_window_seconds
    ):
        connection.execute(
            "UPDATE notification_digests SET state = 'queued' WHERE digest_id = ? AND state = 'collecting'",
            (digest['digest_id'],),
        )
        digest = None

    if digest is None:
        digest = connection.execute(
            """SELECT notification_digests.digest_id, notification_digests.first_event_epoch,
                notification_digests.due_at FROM notification_digests
                JOIN notification_outbox USING (digest_id)
                WHERE notification_digests.chat_id = ? AND notification_digests.state = 'processing'
                    AND notification_outbox.kind = 'availability_digest'
                    AND notification_outbox.state = 'pending'
                    AND notification_outbox.awaiting_refresh = 1
                    AND ? < notification_digests.first_event_epoch + ?
                ORDER BY notification_digests.first_event_epoch DESC LIMIT 1""",
            (chat_id, now, max_window_seconds),
        ).fetchone()

    if digest is None:
        digest_id = uuid.uuid4().hex
        due_at = now + min(silence_seconds, max_window_seconds)
        connection.execute(
            """INSERT INTO notification_digests
                (digest_id, chat_id, is_channel, first_event_epoch, last_event_epoch, due_at, state, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 'collecting', ?)""",
            (
                digest_id,
                chat_id,
                int(is_channel),
                now,
                now,
                due_at,
                datetime.now(timezone.utc).isoformat(timespec='microseconds'),
            ),
        )
        payload = {'method': 'sendRichMessage', 'chat_id': chat_id}
        cursor = connection.execute(
            """INSERT INTO notification_outbox
                (event_id, chat_id, payload_json, created_at, kind, expires_at, digest_id, available_at)
                VALUES (?, ?, ?, ?, 'availability_digest', ?, ?, ?)""",
            (
                f'digest:{digest_id}',
                chat_id,
                json.dumps(payload, ensure_ascii=False),
                datetime.now(timezone.utc).isoformat(timespec='microseconds'),
                now + AVAILABILITY_TTL,
                digest_id,
                due_at,
            ),
        )
        notification_id = cursor.lastrowid
    else:
        digest_id = str(digest['digest_id'])
        notification_id = connection.execute(
            "SELECT id FROM notification_outbox WHERE digest_id = ?",
            (digest_id,),
        ).fetchone()['id']
        due_at = min(
            now + silence_seconds,
            float(digest['first_event_epoch']) + max_window_seconds,
        )

    inserted = connection.execute(
        """INSERT OR IGNORE INTO notification_digest_events
            (digest_id, event_id, recipient_id, status_key, version, detected_epoch, expires_at,
             previous_state, previous_slots_json, new_state, new_slots_json, selections_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            digest_id,
            event_id,
            chat_id,
            status_key,
            version,
            detected_epoch,
            now + AVAILABILITY_TTL,
            previous.get('state') if previous else None,
            json.dumps(previous['slots'], ensure_ascii=False) if previous else None,
            current['state'],
            json.dumps(current['slots'], ensure_ascii=False),
            json.dumps(sorted(selections), ensure_ascii=False),
        ),
    )
    if not inserted.rowcount:
        return

    connection.execute(
        """UPDATE notification_digests SET last_event_epoch = ?, due_at = ?,
            state = CASE WHEN state = 'processing' THEN 'queued' ELSE state END
            WHERE digest_id = ? AND state IN ('collecting', 'processing')""",
        (now, due_at, digest_id),
    )
    connection.execute(
        """UPDATE notification_outbox SET available_at = ?, expires_at = MAX(expires_at, ?),
            awaiting_refresh = 0
            WHERE id = ? AND state = 'pending'""",
        (due_at, now + AVAILABILITY_TTL, notification_id),
    )
    connection.executemany(
        "INSERT OR IGNORE INTO notification_subscriptions VALUES (?, ?, ?)",
        [
            (notification_id, *selection.rsplit('|', 1))
            for selection in selections
            if selection.rpartition('|')[1] and selection.rpartition('|')[2] in ('group', 'individual')
        ],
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
    admin_availability_messages: dict[str, dict] | None = None,
    admin_channel_messages: dict[str, dict] | None = None,
    history_associations: list[dict] | None = None,
    digest_window: tuple[int, int] | None = None,
) -> None:
    excursion_key, separator, mode = str(status_key).rpartition("|")
    if not separator or not excursion_key or mode not in ("group", "individual"):
        raise ValueError(f"Invalid status key: {status_key}")
    with _connection(database_path) as connection, _transaction(connection):
        previous_row = connection.execute(
            "SELECT payload_json FROM statuses WHERE excursion_key = ? AND mode = ?", (excursion_key, mode)
        ).fetchone()
        previous = json.loads(previous_row[0]) if previous_row else {}
        def availability(value):
            return value.get('last_availability') or (
                {'state': value['state'], 'slots': value.get('slots', [])}
                if value.get('state') in ('available', 'none') else None
            )
        payload['availability_version'] = str(previous.get('availability_version') or 'legacy')
        if availability(payload) != availability(previous):
            payload['availability_version'] = uuid.uuid4().hex
        incident = payload.get('state') in ('error', 'unknown')
        payload['incident_version'] = (
            previous.get('incident_version') or uuid.uuid4().hex if incident else ''
        )
        connection.execute(
            """INSERT INTO statuses(excursion_key, mode, payload_json, checked_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(excursion_key, mode) DO UPDATE SET
                payload_json = excluded.payload_json,
                checked_at = excluded.checked_at""",
            (excursion_key, mode, json.dumps(payload, ensure_ascii=False), str(payload.get("checked_at", ""))),
        )
        if payload.get('state') in ('available', 'none'):
            checked_epoch = time.time()
            connection.execute(
                """UPDATE notification_outbox SET available_at = ?, awaiting_refresh = 0, last_error = ''
                    WHERE status_key = ? AND state = 'pending' AND awaiting_refresh = 1 AND expires_at > ?""",
                (checked_epoch, status_key, checked_epoch),
            )
        if event_id and history_associations is not None:
            _record_availability_history(
                connection, event_id, status_key, mode, previous, payload, history_associations
            )
        history_recorded = bool(
            event_id
            and connection.execute(
                "SELECT 1 FROM availability_history WHERE event_id = ?",
                (event_id,),
            ).fetchone()
        )
        if not event_id and not error_event_id:
            if payload.get('state') in ('available', 'none'):
                connection.execute(
                    """UPDATE notification_outbox SET available_at = ?, awaiting_refresh = 0, last_error = ''
                        WHERE kind = 'availability_digest' AND state = 'pending'
                            AND awaiting_refresh = 1 AND expires_at > ? AND digest_id IN (
                                SELECT digest_id FROM notification_digest_events WHERE status_key = ?
                            )""",
                    (time.time(), time.time(), status_key),
                )
            return
        parsed_keys = []
        for selection in changed_keys:
            key, key_separator, key_mode = selection.rpartition("|")
            if key_separator and key and key_mode in ("group", "individual"):
                parsed_keys.append((key, key_mode))
        if not parsed_keys:
            if event_id and admin_availability_messages:
                _enqueue_messages(connection, event_id, admin_availability_messages, status_key,
                                  kind='admin_availability', version=payload['availability_version'])
            if event_id and admin_channel_messages:
                if digest_window and history_recorded:
                    _enqueue_digest_messages(
                        connection, event_id, status_key, payload, previous,
                        admin_channel_messages, set(changed_keys), digest_window, is_channel=True,
                    )
                else:
                    _enqueue_messages(connection, event_id, admin_channel_messages, status_key,
                                      kind='admin_channel_availability', version=payload['availability_version'])
            if error_event_id and admin_messages:
                _enqueue_messages(connection, error_event_id, admin_messages, status_key,
                                  kind='admin_error', version=payload['incident_version'])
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
        if event_id and admin_availability_messages:
            _enqueue_messages(connection, event_id, admin_availability_messages, status_key,
                              kind='admin_availability', version=payload['availability_version'])
        if event_id and admin_channel_messages:
            if digest_window and history_recorded:
                _enqueue_digest_messages(
                    connection, event_id, status_key, payload, previous,
                    admin_channel_messages, set(changed_keys), digest_window, is_channel=True,
                )
            else:
                _enqueue_messages(connection, event_id, admin_channel_messages, status_key,
                                  kind='admin_channel_availability', version=payload['availability_version'])
        for chat_id, selections in subscribers.items():
            if event_id:
                if digest_window and history_recorded:
                    _enqueue_digest_messages(
                        connection, event_id, status_key, payload, previous,
                        {chat_id: {}}, selections, digest_window, is_channel=False,
                    )
                else:
                    message = message_factory(chat_id, selections)
                    _enqueue_messages(connection, event_id, {chat_id: message}, status_key,
                                      kind='availability', version=payload['availability_version'], selections=selections)
        if error_event_id:
            if error_message_factory:
                for chat_id, selections in opted_in_subscribers.items():
                    if admin_messages and chat_id in admin_messages:
                        continue
                    message = error_message_factory(chat_id, selections)
                    _enqueue_messages(connection, error_event_id, {chat_id: message}, status_key,
                                      kind='user_error', version=payload['incident_version'], selections=selections)
            if admin_messages:
                _enqueue_messages(connection, error_event_id, admin_messages, status_key,
                                  kind='admin_error', version=payload['incident_version'])


def _enqueue_digest_messages(
    connection: sqlite3.Connection,
    event_id: str,
    status_key: str,
    payload: dict,
    previous_payload: dict,
    messages: dict[str, dict],
    selections: set[str],
    digest_window: tuple[int, int],
    *,
    is_channel: bool,
) -> None:
    current = _availability_snapshot(payload)
    if current is None:
        return
    previous = _availability_snapshot(previous_payload)
    try:
        detected_epoch = float(payload.get('checked_epoch', time.time()))
    except (TypeError, ValueError):
        detected_epoch = time.time()
    for chat_id in messages:
        _enqueue_availability_digest(
            connection,
            str(chat_id),
            is_channel,
            event_id,
            status_key,
            str(payload.get('availability_version') or 'legacy'),
            detected_epoch,
            previous,
            current,
            set(selections),
            digest_window[0],
            digest_window[1],
        )


def _enqueue_messages(
    connection: sqlite3.Connection,
    event_id: str,
    messages: dict[str, dict],
    status_key: str = "",
    status_checked_at: str = "",
    *,
    kind: str,
    version: str,
    selections: set[str] | None = None,
) -> None:
    created_at = datetime.now(timezone.utc).isoformat()
    for chat_id, message in messages.items():
        connection.execute(
            """INSERT OR IGNORE INTO notification_outbox
            (event_id, chat_id, payload_json, created_at, status_key, status_checked_at, kind, version, expires_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (event_id, str(chat_id), json.dumps(message, ensure_ascii=False), created_at, status_key,
             status_checked_at, kind, version,
             time.time() + (AVAILABILITY_TTL if kind in (
                 'availability', 'admin_availability', 'admin_channel_availability'
             ) else INCIDENT_TTL)),
        )
        notification_id = connection.execute(
            "SELECT id FROM notification_outbox WHERE event_id = ? AND chat_id = ?", (event_id, str(chat_id))
        ).fetchone()[0]
        connection.executemany("INSERT OR IGNORE INTO notification_subscriptions VALUES (?, ?, ?)",
                               [(notification_id, *selection.rsplit('|', 1)) for selection in selections or set()])


def get_availability_history(
    database_path: Path,
    city: str = '',
    query: str = '',
    limit: int = 30,
    offset: int = 0,
    cursor: tuple[str, str] | None = None,
    include_cities: bool = True,
    mode: str = '',
) -> dict:
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or not 1 <= limit <= AVAILABILITY_HISTORY_MAX_PAGE_SIZE
    ):
        raise ValueError(f'limit должен быть от 1 до {AVAILABILITY_HISTORY_MAX_PAGE_SIZE}.')
    if (
        isinstance(offset, bool)
        or not isinstance(offset, int)
        or not 0 <= offset <= AVAILABILITY_HISTORY_MAX_OFFSET
    ):
        raise ValueError(f'offset должен быть от 0 до {AVAILABILITY_HISTORY_MAX_OFFSET}.')
    city_value = str(city or '').strip().casefold()
    query_value = str(query or '').strip().casefold()
    mode_value = str(mode or '').strip().casefold()
    if len(city_value) > 160 or len(query_value) > 160:
        raise ValueError('Параметр фильтра не должен превышать 160 символов.')
    if mode_value and mode_value not in ('group', 'individual'):
        raise ValueError('mode должен быть group или individual.')
    if cursor is not None and (
        not isinstance(cursor, tuple)
        or len(cursor) != 2
        or not all(isinstance(value, str) and value for value in cursor)
        or len(cursor[0]) > 64
        or len(cursor[1]) > 256
    ):
        raise ValueError('Некорректный курсор истории.')
    if not isinstance(include_cities, bool):
        raise ValueError('include_cities должен быть логическим значением.')

    conditions = []
    parameters: list[str | int] = []
    if cursor is not None:
        conditions.append('(detected_at, event_id) < (?, ?)')
        parameters.extend(cursor)
    if city_value:
        conditions.append(
            """EXISTS (
                SELECT 1 FROM availability_history_associations AS city_filter
                WHERE city_filter.event_id = availability_history.event_id
                    AND (city_filter.city_code = ? OR city_filter.city_name_search = ?
                        OR city_filter.city_tag_search = ?)
            )"""
        )
        parameters.extend((city_value, city_value, city_value))
    if mode_value:
        conditions.append('availability_history.mode = ?')
        parameters.append(mode_value)
    if query_value:
        conditions.append(
            """(instr(availability_history.search_text, ?) > 0
                OR (availability_history.mode = 'group' AND
                    (instr('👥 групповая запись group', ?) > 0))
                OR (availability_history.mode = 'individual' AND
                    (instr('🚶 индивидуальная запись individual', ?) > 0)))"""
        )
        parameters.extend((query_value, query_value, query_value))
    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ''
    pagination_clause = 'LIMIT ?' if cursor is not None else 'LIMIT ? OFFSET ?'
    pagination_parameters = (limit + 1,) if cursor is not None else (limit + 1, offset)

    with _connection(database_path) as connection, _read_transaction(connection):
        rows = connection.execute(
            f"""SELECT event_id, detected_at, status_key, mode, record_type, previous_state,
                previous_slots_json, new_state, new_slots_json
            FROM availability_history {where_clause}
            ORDER BY detected_at DESC, event_id DESC {pagination_clause}""",
            (*parameters, *pagination_parameters),
        ).fetchall()
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        event_ids = [row['event_id'] for row in page_rows]
        associations_by_event: dict[str, list[dict]] = {event_id: [] for event_id in event_ids}
        if event_ids:
            placeholders = ', '.join('?' for _ in event_ids)
            association_rows = connection.execute(
                f"""SELECT event_id, city_code, city_name, city_tag, excursion_key,
                    excursion_name, description_url, booking_url
                FROM availability_history_associations
                WHERE event_id IN ({placeholders})
                ORDER BY city_name_search, excursion_name_search, city_code, excursion_key""",
                event_ids,
            ).fetchall()
            for association in association_rows:
                associations_by_event[association['event_id']].append({
                    'city_code': association['city_code'],
                    'city_name': association['city_name'],
                    'city_tag': association['city_tag'],
                    'excursion_key': association['excursion_key'],
                    'excursion_name': association['excursion_name'],
                    'description_url': association['description_url'],
                    'booking_url': association['booking_url'],
                })
        cities = []
        if include_cities:
            cities = connection.execute(
                """SELECT city_code, city_name, city_tag
                FROM availability_history_associations
                GROUP BY city_code, city_name, city_tag, city_name_search
                ORDER BY city_name_search, city_code"""
            ).fetchall()

    events = []
    for row in page_rows:
        events.append({
            'event_id': row['event_id'],
            'detected_at': row['detected_at'],
            'status_key': row['status_key'],
            'mode': row['mode'],
            'record_type': row['record_type'],
            'previous_state': row['previous_state'],
            'previous_slots': json.loads(row['previous_slots_json']) if row['previous_slots_json'] is not None else None,
            'new_state': row['new_state'],
            'new_slots': json.loads(row['new_slots_json']),
            'associations': associations_by_event[row['event_id']],
        })
    result = {
        'events': events,
        'limit': limit,
        'offset': offset,
        'has_more': has_more,
        'next_offset': offset + limit if has_more else None,
        'next_cursor': {
            'detected_at': page_rows[-1]['detected_at'],
            'event_id': page_rows[-1]['event_id'],
        } if has_more and page_rows else None,
    }
    if include_cities:
        result['cities'] = [dict(row) for row in cities]
    return result


def get_availability_series(
    database_path: Path,
    status_keys: set[str],
    days: int = 7,
    retention_days: int = 90,
    now: float | None = None,
) -> dict:
    """Build a last-observed series; missing observations never become zero seats."""
    if days not in (1, 7, 30, 60, 90) or isinstance(days, bool):
        raise ValueError('days должен быть 1, 7, 30, 60 или 90.')
    end = time.time() if now is None else now
    start = end - days * 86400
    cutoff = end - retention_days * 86400
    keys = sorted(status_keys)
    states: dict[str, tuple[int, int]] = {}
    observations = []
    event_count = 0

    def iso(epoch: float) -> str:
        return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec='microseconds')

    def totals(slots: list[dict]) -> tuple[int, int]:
        return sum(slot['seats'] for slot in slots), len(slots)

    with _connection(database_path) as connection, _read_transaction(connection):
        for key in keys:
            baseline = connection.execute(
                """SELECT new_slots_json FROM availability_history
                WHERE status_key = ? AND detected_at >= ? AND detected_at <= ?
                ORDER BY detected_at DESC, event_id DESC LIMIT 1""",
                (key, iso(cutoff), iso(start)),
            ).fetchone()
            if baseline:
                states[key] = totals(json.loads(baseline['new_slots_json']))
            rows = connection.execute(
                """SELECT detected_at, new_slots_json FROM availability_history
                WHERE status_key = ? AND detected_at > ? AND detected_at <= ?
                ORDER BY detected_at, event_id""",
                (key, iso(max(start, cutoff)), iso(end)),
            )
            for row in rows:
                at = datetime.fromisoformat(row['detected_at']).timestamp()
                observations.append((at, key, totals(json.loads(row['new_slots_json']))))
                event_count += 1
            # Unchanged routes may have no retained events. Their current snapshot only
            # establishes knowledge at its own check time, never earlier in the graph.
            url, _, mode = key.rpartition('|')
            row = connection.execute(
                'SELECT payload_json FROM statuses WHERE excursion_key = ? AND mode = ?', (url, mode),
            ).fetchone()
            if row:
                payload = json.loads(row['payload_json'])
                snapshot = _availability_snapshot(payload)
                checked = payload.get('last_success_epoch')
                if checked is None and payload.get('state') in ('available', 'none'):
                    checked = payload.get('checked_epoch')
                if snapshot is not None and isinstance(checked, (int, float)) and cutoff <= checked <= end:
                    if checked <= start:
                        if key not in states:
                            states[key] = totals(snapshot['slots'])
                    else:
                        observations.append((checked, key, totals(snapshot['slots'])))

    seats = sum(value[0] for value in states.values())
    sessions = sum(value[1] for value in states.values())

    def point(at: float) -> dict:
        return {'at': at, 'seats': seats if states else None,
                'sessions': sessions if states else None, 'known_routes': len(states)}

    points = [point(start)]
    observations.sort(key=lambda item: item[0])
    for number, (at, key, value) in enumerate(observations):
        old = states.get(key, (0, 0))
        seats += value[0] - old[0]
        sessions += value[1] - old[1]
        states[key] = value
        if number + 1 < len(observations) and observations[number + 1][0] == at:
            continue
        current = point(at)
        if any(current[field] != points[-1][field] for field in ('seats', 'sessions', 'known_routes')):
            points.append(current)
    if points[-1]['at'] < end:
        points.append(point(end))

    # Keep both metrics' extrema, bucket edges and coverage transitions rather than
    # averaging away a short opening. The response stays bounded for busy cities.
    compressed = len(points) > 1600
    if compressed:
        buckets: dict[int, list[int]] = {}
        for index, value in enumerate(points):
            bucket = min(199, int((value['at'] - start) / (end - start) * 200))
            buckets.setdefault(bucket, []).append(index)
        selected = set()
        for indexes in buckets.values():
            selected.update((indexes[0], indexes[-1]))
            for field in ('seats', 'sessions', 'known_routes'):
                valid = [index for index in indexes if points[index][field] is not None]
                if valid:
                    selected.add(min(valid, key=lambda index: points[index][field]))
                    selected.add(max(valid, key=lambda index: points[index][field]))
        points = [points[index] for index in sorted(selected)]
    return {'start': start, 'end': end, 'days': days, 'retention_days': retention_days,
            'total_routes': len(keys), 'events_count': event_count, 'compressed': compressed, 'points': points}


def _validate_notification_batch(
    connection: sqlite3.Connection,
    now: float,
) -> tuple[set[int], list[str]]:
    cursor_row = connection.execute(
        "SELECT value FROM metadata WHERE key = 'notification_validation_cursor'"
    ).fetchone()
    try:
        cursor_id = max(0, int(cursor_row['value'])) if cursor_row else 0
    except (TypeError, ValueError):
        cursor_id = 0
    rows = connection.execute(OUTBOX_VALIDATION_BATCH_SELECT_SQL, (cursor_id,)).fetchall()
    if not rows and cursor_id:
        rows = connection.execute(OUTBOX_VALIDATION_BATCH_SELECT_SQL, (0,)).fetchall()
        cursor_id = 0
    if not rows:
        return set(), []
    notification_ids = [row['id'] for row in rows]
    placeholders = ', '.join('?' for _ in notification_ids)
    connection.execute(
        f"""UPDATE notification_outbox SET state = 'cancelled', lease_until = 0,
            awaiting_refresh = 0, finished_at = ?,
            last_error = 'Подписка отключена, событие устарело или истёк срок актуальности.'
            WHERE id IN ({placeholders}) AND {OUTDATED_NOTIFICATION_CANCELLATION_CONDITION_SQL}""",
        (
            datetime.fromtimestamp(now, timezone.utc).isoformat(),
            *notification_ids,
            now,
        ),
    )
    cancelled_status_keys = [
        row['status_key']
        for row in connection.execute(
            f"""SELECT status_key FROM notification_outbox
            WHERE id IN ({placeholders}) AND state = 'cancelled'""",
            notification_ids,
        ).fetchall()
    ]
    next_cursor = notification_ids[-1]
    if next_cursor != cursor_id:
        connection.execute(
            """INSERT INTO metadata(key, value) VALUES ('notification_validation_cursor', ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value""",
            (str(next_cursor),),
        )
    return set(notification_ids), cancelled_status_keys


def claim_notification(
    database_path: Path,
    now: float,
    lease_seconds: int = 60,
    on_cancelled: Callable[[list[str]], None] | None = None,
) -> dict | None:
    with _connection(database_path) as connection, _transaction(connection):
        validated_ids, cancelled_status_keys = _validate_notification_batch(connection, now)
        if cancelled_status_keys and on_cancelled is not None:
            on_cancelled(cancelled_status_keys)
        for _ in range(OUTBOX_VALIDATION_BATCH_SIZE):
            row = connection.execute(
                """SELECT notification_outbox.id, notification_outbox.chat_id,
                    notification_outbox.payload_json, notification_outbox.attempts,
                    notification_outbox.kind, notification_outbox.status_key, notification_outbox.version,
                    notification_outbox.expires_at, notification_outbox.created_at,
                    notification_outbox.digest_id
                FROM notification_outbox
                WHERE ((state = 'pending' AND available_at <= ?)
                    OR (state = 'processing' AND lease_until <= ?))
                    AND NOT EXISTS (SELECT 1 FROM chat_cooldowns
                        WHERE chat_id = notification_outbox.chat_id AND until_epoch > ?)
                ORDER BY id LIMIT 1""",
                (now, now, now),
            ).fetchone()
            if row is None:
                return None
            if row['kind'] == 'availability_digest':
                digest = connection.execute(
                    "SELECT state, due_at FROM notification_digests WHERE digest_id = ?",
                    (row['digest_id'],),
                ).fetchone()
                if digest is None or digest['state'] in ('sent', 'cancelled', 'failed'):
                    connection.execute(
                        """UPDATE notification_outbox SET state = 'cancelled', lease_until = 0,
                            finished_at = ?, last_error = 'Окно дайджеста больше недоступно.' WHERE id = ?""",
                        (datetime.fromtimestamp(now, timezone.utc).isoformat(), row['id']),
                    )
                    continue
                if float(row['expires_at']) <= now:
                    connection.execute(
                        """UPDATE notification_outbox SET state = 'cancelled', lease_until = 0,
                            finished_at = ?, last_error = 'Срок актуальности дайджеста истёк.' WHERE id = ?""",
                        (datetime.fromtimestamp(now, timezone.utc).isoformat(), row['id']),
                    )
                    connection.execute(
                        """UPDATE notification_digests SET state = 'cancelled', finished_at = ?
                            WHERE digest_id = ? AND state IN ('collecting', 'queued', 'processing')""",
                        (datetime.fromtimestamp(now, timezone.utc).isoformat(), row['digest_id']),
                    )
                    continue
                if digest['state'] != 'processing' and float(digest['due_at']) > now:
                    connection.execute(
                        "UPDATE notification_outbox SET available_at = ? WHERE id = ? AND state = 'pending'",
                        (float(digest['due_at']), row['id']),
                    )
                    continue
            if row['id'] not in validated_ids:
                connection.execute(
                    OUTDATED_NOTIFICATION_CANCELLATION_BY_ID_SQL,
                    (
                        datetime.fromtimestamp(now, timezone.utc).isoformat(),
                        row['id'],
                        now,
                    ),
                )
                if connection.execute('SELECT changes()').fetchone()[0]:
                    if on_cancelled is not None:
                        on_cancelled([row['status_key']])
                    next_candidate = connection.execute(
                        """SELECT notification_outbox.id
                        FROM notification_outbox
                        WHERE ((state = 'pending' AND available_at <= ?)
                            OR (state = 'processing' AND lease_until <= ?))
                            AND NOT EXISTS (SELECT 1 FROM chat_cooldowns
                                WHERE chat_id = notification_outbox.chat_id AND until_epoch > ?)
                        ORDER BY id LIMIT 1""",
                        (now, now, now),
                    ).fetchone()
                    if next_candidate is not None and next_candidate['id'] in validated_ids:
                        continue
                    return None
            connection.execute(
                """UPDATE notification_outbox SET state = 'processing', attempts = attempts + 1,
                    lease_until = ? WHERE id = ?""",
                (now + lease_seconds, row["id"]),
            )
            if row['kind'] == 'availability_digest':
                connection.execute(
                    """UPDATE notification_digests SET state = 'processing'
                        WHERE digest_id = ? AND state IN ('collecting', 'queued', 'processing')""",
                    (row['digest_id'],),
                )
            return {
                "id": row["id"],
                "chat_id": row["chat_id"],
                "payload": json.loads(row["payload_json"]),
                "attempts": row["attempts"] + 1,
                "kind": row["kind"],
                "status_key": row["status_key"],
                "version": row["version"],
                "expires_at": float(row["expires_at"]),
                "created_at": row["created_at"],
                "digest_id": row['digest_id'],
            }
        return None


def defer_notification_until_refresh(
    database_path: Path,
    notification_id: int,
    reason: str,
    stale_after_seconds: int,
) -> str:
    now = time.time()
    with _connection(database_path) as connection, _transaction(connection):
        notification = connection.execute(
            """SELECT status_key, version, expires_at, state
                FROM notification_outbox WHERE id = ?""",
            (notification_id,),
        ).fetchone()
        if notification is None or notification["state"] != "processing":
            return "cancelled"
        if notification["expires_at"] <= now:
            connection.execute(
                """UPDATE notification_outbox SET state = 'cancelled', lease_until = 0,
                    awaiting_refresh = 0, finished_at = ?, last_error = 'Срок актуальности уведомления истёк.'
                    WHERE id = ? AND state = 'processing'""",
                (datetime.fromtimestamp(now, timezone.utc).isoformat(), notification_id),
            )
            return "cancelled"
        excursion_key, separator, mode = str(notification["status_key"]).rpartition("|")
        if not separator or not excursion_key or mode not in ("group", "individual"):
            connection.execute(
                """UPDATE notification_outbox SET state = 'cancelled', lease_until = 0,
                    awaiting_refresh = 0, finished_at = ?, last_error = 'Не удалось определить маршрут уведомления.'
                    WHERE id = ? AND state = 'processing'""",
                (datetime.fromtimestamp(now, timezone.utc).isoformat(), notification_id),
            )
            return "cancelled"
        status = connection.execute(
            """SELECT payload_json FROM statuses WHERE excursion_key = ? AND mode = ?""",
            (excursion_key, mode),
        ).fetchone()
        try:
            payload = json.loads(status["payload_json"]) if status else {}
        except (json.JSONDecodeError, TypeError):
            payload = {}
        if str(payload.get("availability_version", "legacy")) != str(notification["version"]):
            connection.execute(
                """UPDATE notification_outbox SET state = 'cancelled', lease_until = 0,
                    awaiting_refresh = 0, finished_at = ?, last_error = 'Событие заменено более актуальным статусом.'
                    WHERE id = ? AND state = 'processing'""",
                (datetime.fromtimestamp(now, timezone.utc).isoformat(), notification_id),
            )
            return "cancelled"
        availability = payload.get("last_availability") or payload
        success_epoch = payload.get("last_success_epoch", payload.get("completed_epoch", payload.get("checked_epoch")))
        try:
            success_epoch = float(success_epoch)
        except (TypeError, ValueError):
            success_epoch = None
        fresh = (
            payload.get("state") in ("available", "none")
            and isinstance(availability, dict)
            and availability.get("state") in ("available", "none")
            and (availability.get("state") == "none" or bool(availability.get("slots")))
            and success_epoch is not None
            and now - success_epoch <= stale_after_seconds
        )
        if fresh:
            connection.execute(
                """UPDATE notification_outbox SET state = 'pending', available_at = ?,
                    lease_until = 0, awaiting_refresh = 0, last_error = ''
                    WHERE id = ? AND state = 'processing' AND expires_at > ?""",
                (now, notification_id, now),
            )
            return "ready"
        connection.execute(
            """UPDATE notification_outbox SET state = 'pending', available_at = expires_at,
                lease_until = 0, awaiting_refresh = 1, last_error = ?
                WHERE id = ? AND state = 'processing' AND expires_at > ?""",
            (reason[:1000], notification_id, now),
        )
        return "awaiting_refresh"


def get_notification_delivery_guard(database_path: Path, notification_id: int) -> dict | None:
    with _connection(database_path) as connection:
        row = connection.execute(
            "SELECT state, expires_at FROM notification_outbox WHERE id = ?",
            (notification_id,),
        ).fetchone()
    return {"state": row["state"], "expires_at": float(row["expires_at"])} if row else None


def get_notification_digest(database_path: Path, digest_id: str) -> dict | None:
    with _connection(database_path) as connection, _read_transaction(connection):
        digest = connection.execute(
            """SELECT digest_id, chat_id, is_channel, first_event_epoch, last_event_epoch,
                due_at, state, telegram_message_id, current_page, pages_json, delivered_parts
                FROM notification_digests WHERE digest_id = ?""",
            (digest_id,),
        ).fetchone()
        if digest is None:
            return None
        events = connection.execute(
            """SELECT digest_events.event_id, digest_events.status_key, digest_events.version,
                digest_events.detected_epoch, digest_events.expires_at, digest_events.previous_state,
                digest_events.previous_slots_json, digest_events.new_state, digest_events.new_slots_json,
                digest_events.selections_json, history.record_type
                FROM notification_digest_events AS digest_events
                LEFT JOIN availability_history AS history USING (event_id)
                WHERE digest_events.digest_id = ?
                ORDER BY digest_events.rowid""",
            (digest_id,),
        ).fetchall()
        event_ids = [row['event_id'] for row in events]
        associations_by_event: dict[str, list[dict]] = {event_id: [] for event_id in event_ids}
        if event_ids:
            placeholders = ', '.join('?' for _ in event_ids)
            association_rows = connection.execute(
                f"""SELECT event_id, city_code, city_name, city_tag, excursion_key, excursion_name,
                    description_url, booking_url FROM availability_history_associations
                    WHERE event_id IN ({placeholders}) ORDER BY city_name, excursion_name""",
                event_ids,
            ).fetchall()
            for row in association_rows:
                associations_by_event[row['event_id']].append(dict(row))
    result = dict(digest)
    result['is_channel'] = bool(result['is_channel'])
    result['pages'] = json.loads(result.pop('pages_json') or '[]')
    result['events'] = []
    for row in events:
        event = dict(row)
        previous_slots_json = event.pop('previous_slots_json')
        event['previous_slots'] = json.loads(previous_slots_json) if previous_slots_json is not None else None
        event['new_slots'] = json.loads(event.pop('new_slots_json'))
        event['selections'] = set(json.loads(event.pop('selections_json')))
        event['associations'] = associations_by_event.get(event['event_id'], [])
        result['events'].append(event)
    return result


def save_notification_digest_pages(
    database_path: Path,
    digest_id: str,
    chat_id: str,
    message_id: int,
    pages: list[str],
) -> bool:
    if not pages or isinstance(message_id, bool) or not isinstance(message_id, int):
        return False
    with _connection(database_path) as connection, _transaction(connection):
        cursor = connection.execute(
            """UPDATE notification_digests SET telegram_message_id = ?, pages_json = ?, current_page = 0
                WHERE digest_id = ? AND chat_id = ? AND is_channel = 0 AND state = 'processing'""",
            (message_id, json.dumps(pages, ensure_ascii=False), digest_id, str(chat_id)),
        )
    return cursor.rowcount == 1


def save_notification_digest_rendered_pages(
    database_path: Path,
    digest_id: str,
    pages: list[str],
) -> bool:
    if not pages:
        return False
    with _connection(database_path) as connection, _transaction(connection):
        cursor = connection.execute(
            """UPDATE notification_digests SET pages_json = ?
                WHERE digest_id = ? AND state = 'processing'
                    AND telegram_message_id IS NULL AND delivered_parts = 0""",
            (json.dumps(pages, ensure_ascii=False), digest_id),
        )
    return cursor.rowcount == 1


def get_notification_digest_page(
    database_path: Path,
    digest_id: str,
    chat_id: str,
    message_id: int,
) -> dict | None:
    with _connection(database_path) as connection:
        row = connection.execute(
            """SELECT pages_json, current_page FROM notification_digests
                WHERE digest_id = ? AND chat_id = ? AND is_channel = 0 AND state = 'sent'
                    AND telegram_message_id = ?""",
            (digest_id, str(chat_id), message_id),
        ).fetchone()
    if row is None:
        return None
    return {'pages': json.loads(row['pages_json']), 'current_page': int(row['current_page'])}


def set_notification_digest_page(
    database_path: Path,
    digest_id: str,
    chat_id: str,
    message_id: int,
    page_index: int,
) -> bool:
    with _connection(database_path) as connection, _transaction(connection):
        row = connection.execute(
            """SELECT pages_json FROM notification_digests
                WHERE digest_id = ? AND chat_id = ? AND is_channel = 0 AND state = 'sent'
                    AND telegram_message_id = ?""",
            (digest_id, str(chat_id), message_id),
        ).fetchone()
        if row is None:
            return False
        pages = json.loads(row['pages_json'])
        if not isinstance(pages, list) or not 0 <= page_index < len(pages):
            return False
        connection.execute(
            "UPDATE notification_digests SET current_page = ? WHERE digest_id = ?",
            (page_index, digest_id),
        )
    return True


def mark_notification_digest_part_delivered(
    database_path: Path,
    digest_id: str,
    delivered_parts: int,
) -> None:
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """UPDATE notification_digests SET delivered_parts = MAX(delivered_parts, ?)
                WHERE digest_id = ? AND is_channel = 1 AND state = 'processing'""",
            (delivered_parts, digest_id),
        )


def notification_refresh_status_keys(database_path: Path, now: float | None = None) -> set[str]:
    now = time.time() if now is None else now
    with _connection(database_path) as connection:
        rows = connection.execute(
            """SELECT DISTINCT status_key FROM notification_outbox
                WHERE state = 'pending' AND awaiting_refresh = 1 AND expires_at > ?
                    AND status_key != ''""",
            (now,),
        ).fetchall()
        digest_rows = connection.execute(
            """SELECT DISTINCT digest_events.status_key FROM notification_outbox
                JOIN notification_digest_events AS digest_events USING (digest_id)
                WHERE notification_outbox.kind = 'availability_digest'
                    AND notification_outbox.state = 'pending'
                    AND notification_outbox.awaiting_refresh = 1
                    AND notification_outbox.expires_at > ?""",
            (now,),
        ).fetchall()
    return {row['status_key'] for row in rows} | {row['status_key'] for row in digest_rows}


def defer_notification(database_path: Path, notification_id: int, reason: str, delay: float) -> None:
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute("""UPDATE notification_outbox SET state = 'pending', available_at = ?,
            lease_until = 0, last_error = ? WHERE id = ? AND state = 'processing'""",
                           (time.time() + delay, reason[:1000], notification_id))


def defer_notification_digest_until_refresh(
    database_path: Path,
    notification_id: int,
    reason: str,
) -> None:
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """UPDATE notification_outbox SET state = 'pending', available_at = expires_at,
                lease_until = 0, awaiting_refresh = 1, last_error = ?
                WHERE id = ? AND kind = 'availability_digest' AND state = 'processing'""",
            (reason[:1000], notification_id),
        )


def cancel_notification(database_path: Path, notification_id: int, reason: str) -> None:
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute("""UPDATE notification_outbox SET state = 'cancelled', lease_until = 0,
            finished_at = ?, last_error = ? WHERE id = ? AND state = 'processing'""",
                           (datetime.now(timezone.utc).isoformat(), reason[:1000], notification_id))
        connection.execute(
            """UPDATE notification_digests SET state = 'cancelled', finished_at = ?
                WHERE digest_id = (SELECT digest_id FROM notification_outbox WHERE id = ?)
                    AND state = 'processing'""",
            (datetime.now(timezone.utc).isoformat(), notification_id),
        )


def finish_notification(database_path: Path, notification_id: int) -> None:
    sent_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """UPDATE notification_outbox SET state = 'sent', sent_at = ?, lease_until = 0,
                last_error = '', finished_at = ? WHERE id = ? AND state = 'processing'""",
            (sent_at, sent_at, notification_id),
        )
        connection.execute(
            """UPDATE notification_digests SET state = 'sent', finished_at = ?
                WHERE digest_id = (SELECT digest_id FROM notification_outbox WHERE id = ?)
                    AND state = 'processing'""",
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
    available_at = time.time() + delay
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute(
            """UPDATE notification_outbox SET state = 'pending', available_at = ?, lease_until = 0,
                last_error = ? WHERE id = ? AND state = 'processing'""",
            (available_at, error[:1000], notification_id),
        )
        if retry_after:
            connection.execute(
                """INSERT INTO chat_cooldowns(chat_id, until_epoch)
                SELECT chat_id, ? FROM notification_outbox WHERE id = ?
                ON CONFLICT(chat_id) DO UPDATE SET until_epoch = MAX(until_epoch, excluded.until_epoch)""",
                (available_at, notification_id),
            )


def fail_notification(database_path: Path, notification_id: int, reason: str) -> None:
    with _connection(database_path) as connection, _transaction(connection):
        connection.execute("""UPDATE notification_outbox SET state = 'failed', lease_until = 0,
            finished_at = ?, last_error = ? WHERE id = ? AND state = 'processing'""",
                           (datetime.now(timezone.utc).isoformat(), reason[:1000], notification_id))
        connection.execute(
            """UPDATE notification_digests SET state = 'failed', finished_at = ?
                WHERE digest_id = (SELECT digest_id FROM notification_outbox WHERE id = ?)
                    AND state = 'processing'""",
            (datetime.now(timezone.utc).isoformat(), notification_id),
        )


def get_notification_state(database_path: Path, notification_id: int) -> str | None:
    with _connection(database_path) as connection:
        row = connection.execute(
            "SELECT state FROM notification_outbox WHERE id = ?",
            (notification_id,),
        ).fetchone()
    return str(row['state']) if row else None


def queue_metrics(database_path: Path, now: float) -> dict:
    with _connection(database_path) as connection:
        row = connection.execute("""SELECT COUNT(*) AS pending, MIN(created_at) AS oldest,
            MIN(MAX(?, CASE WHEN state = 'processing' THEN lease_until ELSE available_at END,
                COALESCE((SELECT until_epoch FROM chat_cooldowns
                WHERE chat_id = notification_outbox.chat_id), 0))) AS next_attempt
            FROM notification_outbox WHERE state IN ('pending', 'processing')""", (now,)).fetchone()
    return {'pending': row['pending'],
            'oldest_pending_age_seconds': max(0, now - datetime.fromisoformat(row['oldest']).timestamp()) if row['oldest'] else None,
            'next_attempt_epoch': row['next_attempt']}


def cleanup_database(
    database_path: Path,
    now: float | None = None,
    availability_history_days: int = 90,
) -> dict:
    if (
        isinstance(availability_history_days, bool)
        or not isinstance(availability_history_days, int)
        or availability_history_days < 1
    ):
        raise ValueError('availability_history_days должен быть положительным целым числом.')
    now = time.time() if now is None else now
    now_utc = datetime.fromtimestamp(now, timezone.utc)
    outbox_cutoff = (now_utc - timedelta(days=30)).isoformat()
    processed_updates_cutoff = (now_utc - timedelta(days=7)).isoformat()
    history_cutoff = (now_utc - timedelta(days=availability_history_days)).isoformat(timespec='microseconds')
    with _connection(database_path) as connection, _transaction(connection):
        outbox = connection.execute("DELETE FROM notification_outbox WHERE state IN ('sent', 'cancelled', 'failed') AND finished_at < ?",
                                    (outbox_cutoff,)).rowcount
        updates = connection.execute("DELETE FROM processed_updates WHERE processed_at < ?",
                                     (processed_updates_cutoff,)).rowcount
        connection.execute("DELETE FROM chat_cooldowns WHERE until_epoch <= ?", (now,))
        connection.execute(
            """DELETE FROM notification_digests
                WHERE state IN ('sent', 'cancelled', 'failed') AND finished_at < ?""",
            (outbox_cutoff,),
        )
        connection.execute("DELETE FROM availability_history WHERE detected_at < ?", (history_cutoff,))
    return {'outbox': outbox, 'processed_updates': updates}


def backup_database(database_path: Path, destination: Path) -> None:
    if not database_path.is_file():
        raise ValueError('Исходная SQLite не найдена.')
    if database_path.resolve() == destination.resolve() or destination.exists():
        raise ValueError('Резервная копия должна быть новым отдельным файлом.')
    destination.parent.mkdir(parents=True, exist_ok=True)
    with _connection(database_path) as source, closing(sqlite3.connect(destination)) as backup:
        source.backup(backup)
        if backup.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
            raise DatabaseIntegrityError('Резервная копия SQLite не прошла integrity_check.')


def _validate_restore_source(path: Path) -> None:
    """Recognize the historical bot schema before touching the destination."""
    required = {
        'metadata': {'key', 'value'},
        'users': {'chat_id', 'created_at', 'updated_at'},
        'subscriptions': {'chat_id', 'excursion_key', 'mode', 'created_at'},
        'statuses': {'excursion_key', 'mode', 'payload_json', 'checked_at'},
    }
    with closing(sqlite3.connect(f'{path.resolve().as_uri()}?mode=ro', uri=True)) as connection:
        if connection.execute('PRAGMA integrity_check').fetchall() != [('ok',)]:
            raise ValueError('Источник не прошёл integrity_check.')
        for table, columns in required.items():
            actual = {row[1] for row in connection.execute(f'PRAGMA table_info({table})')}
            if not columns <= actual:
                raise ValueError(f'Источник не принадлежит схеме бота: {table}.')
        row = connection.execute("SELECT value FROM metadata WHERE key = 'schema_version'").fetchone()
        try:
            version = int(row[0]) if row else 0
        except (ValueError, TypeError) as error:
            raise ValueError('Некорректная версия схемы SQLite.') from error
        if version < 0 or version > int(SCHEMA_VERSION):
            raise ValueError(f'Неподдерживаемая версия SQLite: {version}')
    # Exercise supported migrations on a disposable copy, never on the source.
    probe = path.with_name(path.name + '.validate-' + uuid.uuid4().hex)
    try:
        backup_database(path, probe)
        initialize_database(probe, probe.with_suffix('.absent-json'), [])
        with _connection(probe) as connection:
            connection.execute(
                'SELECT settings_revision, monitoring_error_notifications, status_layout, '
                'availability_notification_mode, notify_on_closed_availability FROM users LIMIT 0'
            )
            connection.execute(
                'SELECT kind, version, expires_at, finished_at, awaiting_refresh, digest_id '
                'FROM notification_outbox LIMIT 0'
            )
            connection.execute(
                "SELECT digest_id, chat_id, is_channel, first_event_epoch, due_at, state, pages_json "
                "FROM notification_digests LIMIT 0"
            )
            connection.execute(
                "SELECT digest_id, event_id, recipient_id, status_key, version, selections_json "
                "FROM notification_digest_events LIMIT 0"
            )
            connection.execute('SELECT notification_id, excursion_key, mode FROM notification_subscriptions LIMIT 0')
            connection.execute('SELECT update_id, processed_at FROM processed_updates LIMIT 0')
            connection.execute('SELECT chat_id, until_epoch FROM chat_cooldowns LIMIT 0')
            connection.execute(
                """SELECT event_id, detected_at, status_key, mode, record_type, previous_state,
                    previous_slots_json, new_state, new_slots_json, search_text
                FROM availability_history LIMIT 0"""
            )
            connection.execute(
                """SELECT event_id, city_code, city_name, city_tag, excursion_key, excursion_name,
                    description_url, booking_url FROM availability_history_associations LIMIT 0"""
            )
            if connection.execute('PRAGMA foreign_key_check').fetchone() is not None:
                raise ValueError('Нарушена ссылочная целостность схемы бота.')
            for row in connection.execute("SELECT excursion_key, mode, payload_json FROM statuses"):
                record_key = f"{row['excursion_key']}|{row['mode']}"
                try:
                    payload = json.loads(row['payload_json'])
                except (json.JSONDecodeError, TypeError) as error:
                    raise ValueError(f'Некорректная запись statuses[{record_key}]: повреждён JSON.') from error
                if not isinstance(payload, dict):
                    raise ValueError(f'Некорректная запись statuses[{record_key}]: ожидается JSON-объект.')
                for suffix, availability in (('', payload), ('.last_availability', payload.get('last_availability'))):
                    if availability is None:
                        continue
                    if not isinstance(availability, dict):
                        raise ValueError(f'Некорректная запись statuses[{record_key}]{suffix}: ожидался объект.')
                    if availability.get('state') != 'available':
                        continue
                    slots = availability.get('slots')
                    if not isinstance(slots, list):
                        raise ValueError(f'Некорректная запись statuses[{record_key}]{suffix}.slots: ожидается список.')
                    for index, slot in enumerate(slots):
                        field_path = f'statuses[{record_key}]{suffix}.slots[{index}]'
                        if not isinstance(slot, dict) or not all(field in slot for field in ('date', 'time', 'seats')):
                            raise ValueError(f'Некорректная запись {field_path}: не хватает date, time или seats.')
                        try:
                            datetime.strptime(f"{slot['date']} {slot['time']}", '%d.%m.%Y %H:%M')
                        except (KeyError, TypeError, ValueError) as error:
                            raise ValueError(f'Некорректная запись {field_path}.date/time.') from error
                        seats = slot['seats']
                        if isinstance(seats, bool) or not isinstance(seats, int) or seats <= 0:
                            raise ValueError(f'Некорректная запись {field_path}.seats.')
            for row in connection.execute(
                """SELECT event_id, record_type, previous_state, previous_slots_json, new_state, new_slots_json
                FROM availability_history"""
            ):
                if row['record_type'] not in ('initial', 'change') or (
                    (row['record_type'] == 'initial') != (
                        row['previous_state'] is None and row['previous_slots_json'] is None
                    )
                ):
                    raise ValueError(f"Некорректная запись availability_history[{row['event_id']}].record_type.")
                for suffix, state, slots_json in (
                    ('previous', row['previous_state'], row['previous_slots_json']),
                    ('new', row['new_state'], row['new_slots_json']),
                ):
                    if state is None and slots_json is None:
                        continue
                    try:
                        slots = json.loads(slots_json)
                    except (json.JSONDecodeError, TypeError) as error:
                        raise ValueError(
                            f"Некорректная запись availability_history[{row['event_id']}].{suffix}_slots_json."
                        ) from error
                    if state not in ('available', 'none') or not isinstance(slots, list):
                        raise ValueError(
                            f"Некорректная запись availability_history[{row['event_id']}].{suffix} доступности."
                        )
                    if (state == 'available' and not slots) or (state == 'none' and slots):
                        raise ValueError(
                            f"Некорректная запись availability_history[{row['event_id']}].{suffix}: "
                            'список сеансов не соответствует состоянию.'
                        )
                    for index, slot in enumerate(slots):
                        field_path = f"availability_history[{row['event_id']}].{suffix}_slots[{index}]"
                        if not isinstance(slot, dict) or not all(
                            field in slot for field in ('date', 'time', 'seats')
                        ):
                            raise ValueError(f'Некорректная запись {field_path}: не хватает date, time или seats.')
                        if not isinstance(slot['date'], str) or not isinstance(slot['time'], str):
                            raise ValueError(f'Некорректная запись {field_path}.date/time.')
                        try:
                            parsed_datetime = datetime.strptime(
                                f"{slot['date']} {slot['time']}", '%d.%m.%Y %H:%M'
                            )
                        except ValueError as error:
                            raise ValueError(f'Некорректная запись {field_path}.date/time.') from error
                        if parsed_datetime.strftime('%d.%m.%Y %H:%M') != f"{slot['date']} {slot['time']}":
                            raise ValueError(f'Некорректная запись {field_path}.date/time.')
                        seats = slot['seats']
                        if isinstance(seats, bool) or not isinstance(seats, int) or seats <= 0:
                            raise ValueError(f'Некорректная запись {field_path}.seats.')
            for row in connection.execute("SELECT id, kind, payload_json FROM notification_outbox"):
                try:
                    payload = json.loads(row['payload_json'])
                except (json.JSONDecodeError, TypeError) as error:
                    raise ValueError(f"Некорректная запись notification_outbox[{row['id']}].payload_json.") from error
                if not isinstance(payload, dict) or payload.get('method') not in ('sendMessage', 'sendRichMessage'):
                    raise ValueError(f"Некорректная запись notification_outbox[{row['id']}]: неверный формат сообщения.")
                if isinstance(payload.get('chat_id'), bool) or not isinstance(payload.get('chat_id'), (str, int)) or not payload.get('chat_id'):
                    raise ValueError(
                        f"Некорректная запись notification_outbox[{row['id']}]: "
                        'не хватает chat_id.'
                    )
                if row['kind'] not in (
                    'legacy', 'availability', 'admin_availability', 'admin_channel_availability',
                    'user_error', 'admin_error', 'availability_digest'
                ):
                    raise ValueError(f"Некорректная запись notification_outbox[{row['id']}].kind.")
                if row['kind'] in ('user_error', 'admin_error') and payload['method'] != 'sendMessage':
                    raise ValueError(f"Некорректная запись notification_outbox[{row['id']}].method для {row['kind']}.")
                if row['kind'] in (
                    'availability', 'admin_availability', 'admin_channel_availability',
                    'availability_digest',
                ):
                    if ('message' not in payload and payload['method'] != 'sendRichMessage') or (
                        'message' in payload and not isinstance(payload['message'], str)
                    ):
                        raise ValueError(
                            f"Некорректная запись notification_outbox[{row['id']}]: "
                            'неверный формат availability.'
                        )
                elif not isinstance(payload.get('message'), str):
                    raise ValueError(
                        f"Некорректная запись notification_outbox[{row['id']}]: не хватает message."
                    )
        notification_refresh_status_keys(probe)
        claim_notification(probe, time.time())
        get_availability_history(probe, limit=1)
    finally:
        for suffix in ('', '-wal', '-shm'):
            probe.with_name(probe.name + suffix).unlink(missing_ok=True)


def restore_database(backup_path: Path, database_path: Path) -> Path | None:
    """Restore while the service is stopped; keep a consistent pre-restore copy."""
    if not backup_path.is_file() or backup_path.resolve() == database_path.resolve():
        raise ValueError('Укажите существующую отдельную резервную копию.')
    temporary = database_path.with_name(database_path.name + '.restore-' + uuid.uuid4().hex)
    previous = None
    try:
        backup_database(backup_path, temporary)
        _validate_restore_source(temporary)
        if database_path.exists():
            previous = database_path.with_name(database_path.name + '.before-restore-' + uuid.uuid4().hex)
            # Preserve bytes and sidecars before opening a potentially damaged DB.
            # Even a failed backup/checkpoint must leave recoverable input files.
            for suffix in ('', '-wal', '-shm'):
                original = database_path.with_name(database_path.name + suffix)
                if original.exists():
                    shutil.copy2(original, previous.with_name(previous.name + '.raw' + suffix))
            with database_path.open('rb') as current_database:
                is_sqlite_file = current_database.read(16) == b'SQLite format 3\x00'
            if is_sqlite_file:
                try:
                    backup_database(database_path, previous)
                except (sqlite3.DatabaseError, DatabaseIntegrityError) as error:
                    if isinstance(error, sqlite3.DatabaseError) and (
                        getattr(error, 'sqlite_errorcode', 0) & 0xff
                    ) not in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):
                        raise
                    previous.unlink(missing_ok=True)
                    previous = previous.with_name(previous.name + '.raw')
            else:
                previous = previous.with_name(previous.name + '.raw')
        # With all service connections closed, old sidecars must not be replayed
        # against the restored main file.
        for suffix in ('-wal', '-shm'):
            database_path.with_name(database_path.name + suffix).unlink(missing_ok=True)
        temporary.replace(database_path)
    finally:
        temporary.unlink(missing_ok=True)
        for suffix in ('-wal', '-shm'):
            temporary.with_name(temporary.name + suffix).unlink(missing_ok=True)
    return previous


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


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description='Согласованная резервная копия SQLite (включает WAL).')
    parser.add_argument('command', choices=['backup', 'check', 'restore'])
    parser.add_argument('database', type=Path)
    parser.add_argument('destination', type=Path, nargs='?')
    parser.add_argument('--offline', action='store_true', help='Подтверждение остановки сервиса для восстановления.')
    args = parser.parse_args()
    if not args.database.is_file():
        parser.error('Исходная SQLite не найдена.')
    if args.command == 'restore':
        if not args.offline or args.destination is None:
            parser.error('Остановите сервис, укажите файл назначения и --offline.')
        previous = restore_database(args.database, args.destination)
        print(f'Восстановлено: {args.destination}; состояние перед откатом: {previous}')
    elif args.command == 'backup':
        if args.destination is None:
            parser.error('Укажите отдельный файл резервной копии.')
        backup_database(args.database, args.destination)
        print(f'Резервная копия проверена: {args.destination}')
    else:
        with closing(sqlite3.connect(f'{args.database.resolve().as_uri()}?mode=ro', uri=True)) as connection:
            result = connection.execute('PRAGMA integrity_check').fetchone()[0]
        if result != 'ok':
            raise SystemExit(result)
        print('integrity_check: ok')
