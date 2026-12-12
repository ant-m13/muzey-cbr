"""Compare full-queue claim validation with bounded candidate validation.

Only temporary databases are created. It reports one-task claims, full queue
drains, and status reads for a complete one-route recipient selection.
"""

import json
import platform
import sqlite3
import statistics
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import bot
import storage


STATUS_COUNT = 368
REPEATS = 9
DRAIN_REPEATS = 1
DRAIN_QUEUE_SIZES = (100, 250)
FIXED_NOW = 1_800_000_000.0
BENCHMARK_VERSION = 'queue-benchmark-v1'
SLOT = {'date': '01.01.2099', 'time': '14:00', 'seats': 3}

BASELINE_CANCELLATION_SQL = """UPDATE notification_outbox
    SET state = 'cancelled', lease_until = 0,
        finished_at = ?, last_error = 'Подписка отключена, событие устарело или истёк срок актуальности.'
    WHERE state IN ('pending', 'processing') AND (
        expires_at <= ? OR NOT EXISTS (
            SELECT 1 FROM statuses WHERE excursion_key || '|' || mode = notification_outbox.status_key
                AND CASE WHEN notification_outbox.kind IN (
                    'availability', 'admin_availability', 'admin_channel_availability'
                )
                    THEN CAST(json_extract(payload_json, '$.availability_version') AS TEXT) = notification_outbox.version
                    ELSE json_extract(payload_json, '$.state') IN ('error', 'unknown')
                        AND json_extract(payload_json, '$.incident_version') = notification_outbox.version END
        ) OR (kind NOT IN ('admin_error', 'admin_availability', 'admin_channel_availability') AND NOT EXISTS (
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


def claim_notification_before(database_path: Path, now: float, lease_seconds: int = 60) -> dict | None:
    """Pre-change function from commit 071392f, kept here as the baseline."""
    with storage._connection(database_path) as connection, storage._transaction(connection):
        connection.execute(
            """UPDATE notification_outbox SET state = 'cancelled', lease_until = 0,
                finished_at = ?, last_error = 'Общая рассылка в личные чаты заменена каналом.'
                WHERE kind = 'admin_availability' AND state IN ('pending', 'processing')""",
            (datetime.fromtimestamp(now, timezone.utc).isoformat(),),
        )
        connection.execute(
            BASELINE_CANCELLATION_SQL,
            (datetime.fromtimestamp(now, timezone.utc).isoformat(), now),
        )
        row = connection.execute(
            """SELECT notification_outbox.id, notification_outbox.chat_id,
                notification_outbox.payload_json, notification_outbox.attempts,
                notification_outbox.kind, notification_outbox.status_key, notification_outbox.version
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
        connection.execute(
            """UPDATE notification_outbox SET state = 'processing', attempts = attempts + 1,
                lease_until = ? WHERE id = ?""",
            (now + lease_seconds, row['id']),
        )
        return {
            'id': row['id'],
            'chat_id': row['chat_id'],
            'payload': json.loads(row['payload_json']),
            'attempts': row['attempts'] + 1,
            'kind': row['kind'],
            'status_key': row['status_key'],
            'version': row['version'],
        }


def create_database(database_path: Path, routes: list[dict], queue_size: int) -> str:
    storage.initialize_database(database_path, database_path.parent / 'absent-state.json', [])
    route = routes[-1]
    route_key, mode = next(iter(sorted(route['subscription_keys']))).rsplit('|', 1)
    status_keys = list(dict.fromkeys(item['status_key'] for item in routes))
    if len(status_keys) > STATUS_COUNT:
        raise RuntimeError(f'В каталоге {len(status_keys)} маршрутов, ожидалось не больше {STATUS_COUNT}.')
    snapshots = {
        status_key: {
            'state': 'available',
            'slots': [SLOT],
            'checked_epoch': FIXED_NOW,
            'availability_version': BENCHMARK_VERSION,
            'incident_version': '',
        }
        for status_key in status_keys
    }
    while len(snapshots) < STATUS_COUNT:
        snapshots[f'benchmark:status-{len(snapshots)}|group'] = {
            'state': 'none',
            'slots': [],
            'checked_epoch': FIXED_NOW,
            'availability_version': BENCHMARK_VERSION,
            'incident_version': '',
        }
    storage.save_statuses(database_path, snapshots)
    created_at = datetime.fromtimestamp(FIXED_NOW, timezone.utc).isoformat(timespec='seconds')
    payload_template = {'method': 'sendMessage', 'message': 'benchmark'}
    selection = sorted(route['subscription_keys'])[0]
    selection_key, selection_mode = selection.rsplit('|', 1)
    with storage._connection(database_path) as connection, storage._transaction(connection):
        connection.executemany(
            'INSERT INTO users(chat_id, created_at, updated_at) VALUES (?, ?, ?)',
            [(f'benchmark-{number}', created_at, created_at) for number in range(queue_size)],
        )
        connection.executemany(
            'INSERT INTO subscriptions(chat_id, excursion_key, mode, created_at) VALUES (?, ?, ?, ?)',
            [(f'benchmark-{number}', route_key, mode, created_at) for number in range(queue_size)],
        )
        for number in range(queue_size):
            chat_id = f'benchmark-{number}'
            payload = {**payload_template, 'chat_id': chat_id}
            cursor = connection.execute(
                """INSERT INTO notification_outbox
                    (event_id, chat_id, payload_json, created_at, status_key, kind, version, expires_at)
                    VALUES (?, ?, ?, ?, ?, 'availability', ?, ?)""",
                (f'event-{number}', chat_id, json.dumps(payload), created_at, route['status_key'],
                 BENCHMARK_VERSION, FIXED_NOW + storage.AVAILABILITY_TTL),
            )
            connection.execute(
                'INSERT INTO notification_subscriptions(notification_id, excursion_key, mode) VALUES (?, ?, ?)',
                (cursor.lastrowid, selection_key, selection_mode),
            )
    return route['status_key']


def measure_one(claim, database_path: Path) -> float:
    started = time.perf_counter()
    claimed = claim(database_path, FIXED_NOW)
    elapsed_ms = (time.perf_counter() - started) * 1000
    if claimed is None:
        raise RuntimeError(f'Ожидаемое задание не выдано из {database_path.name}.')
    with storage._connection(database_path) as connection, storage._transaction(connection):
        connection.execute(
            "UPDATE notification_outbox SET state = 'pending', attempts = 0, lease_until = 0 WHERE id = ?",
            (claimed['id'],),
        )
    return elapsed_ms


def drain_queue(claim, database_path: Path, expected_count: int) -> tuple[float, int]:
    started = time.perf_counter()
    processed = 0
    while True:
        notification = claim(database_path, FIXED_NOW)
        if notification is None:
            break
        storage.finish_notification(database_path, notification['id'])
        processed += 1
        if processed > expected_count:
            raise RuntimeError(f'Очередь {database_path.name} выдала больше ожидаемых задач.')
    elapsed = time.perf_counter() - started
    if processed != expected_count:
        raise RuntimeError(
            f'Очередь {database_path.name}: обработано {processed} из {expected_count} задач.'
        )
    return elapsed, processed


def explain(database_path: Path, sql: str, parameters: tuple | None = None) -> list[str]:
    if parameters is None:
        parameters = (datetime.fromtimestamp(FIXED_NOW, timezone.utc).isoformat(), FIXED_NOW)
    with storage._connection(database_path) as connection:
        rows = connection.execute(
            'EXPLAIN QUERY PLAN ' + sql,
            parameters,
        ).fetchall()
    return [row['detail'] for row in rows]


def run() -> dict:
    routes = bot.catalog_booking_routes()
    root = Path('/dev/shm') if Path('/dev/shm').is_dir() else None
    with tempfile.TemporaryDirectory(dir=root) as directory:
        temp_root = Path(directory)
        report = {
            'python': sys.version,
            'sqlite': sqlite3.sqlite_version,
            'platform': platform.platform(),
            'temporary_database_location': 'tmpfs' if root else 'system temporary directory',
            'catalog_routes': len(routes),
            'statuses': STATUS_COUNT,
            'route_status_key': routes[-1]['status_key'],
            'repeats': REPEATS,
            'whole_queue_repeats': DRAIN_REPEATS,
            'whole_queue_sizes': DRAIN_QUEUE_SIZES,
            'query_plans': {},
            'claim_median_ms': {},
            'whole_queue_median_seconds': {},
            'selected_status_read_median_ms': {},
        }
        plan_db = temp_root / 'plan.sqlite3'
        create_database(plan_db, routes, 100)
        candidate_query = """SELECT notification_outbox.id
            FROM notification_outbox
            WHERE ((state = 'pending' AND available_at <= ?)
                OR (state = 'processing' AND lease_until <= ?))
                AND NOT EXISTS (SELECT 1 FROM chat_cooldowns
                    WHERE chat_id = notification_outbox.chat_id AND until_epoch > ?)
            ORDER BY id LIMIT 1"""
        report['query_plans'] = {
            'before_full_queue_validation': explain(plan_db, BASELINE_CANCELLATION_SQL),
            'after_ready_candidate_lookup': explain(
                plan_db,
                candidate_query,
                (FIXED_NOW, FIXED_NOW, FIXED_NOW),
            ),
            'after_single_candidate_validation': explain(
                plan_db,
                storage.OUTDATED_NOTIFICATION_CANCELLATION_BY_ID_SQL,
                (datetime.fromtimestamp(FIXED_NOW, timezone.utc).isoformat(), 1, FIXED_NOW),
            ),
        }
        selected_status_keys = {routes[-1]['status_key']}
        full_status_samples, selected_status_samples = [], []
        for _ in range(REPEATS):
            started = time.perf_counter()
            all_statuses = storage.get_statuses(plan_db)
            full_status_samples.append((time.perf_counter() - started) * 1000)
            started = time.perf_counter()
            selected_statuses = storage.get_statuses(plan_db, selected_status_keys)
            selected_status_samples.append((time.perf_counter() - started) * 1000)
            expected_statuses = {
                key: all_statuses[key] for key in selected_status_keys if key in all_statuses
            }
            if selected_statuses != expected_statuses:
                raise RuntimeError('Ограниченная выборка статусов отличается от полной подборки.')
        report['selected_status_read_median_ms'] = {
            'all': round(statistics.median(full_status_samples), 3),
            'selection': round(statistics.median(selected_status_samples), 3),
            'statuses_in_selection': len(selected_status_keys),
        }
        for queue_size in (100, 250, 1000, 2500):
            before_db = temp_root / f'before-{queue_size}.sqlite3'
            after_db = temp_root / f'after-{queue_size}.sqlite3'
            create_database(before_db, routes, queue_size)
            create_database(after_db, routes, queue_size)
            measure_one(claim_notification_before, before_db)
            measure_one(storage.claim_notification, after_db)
            samples = {'before': [], 'after': []}
            claimers = {'before': claim_notification_before, 'after': storage.claim_notification}
            databases = {'before': before_db, 'after': after_db}
            for repeat in range(REPEATS):
                order = ('before', 'after') if repeat % 2 == 0 else ('after', 'before')
                for variant in order:
                    samples[variant].append(measure_one(claimers[variant], databases[variant]))
            report['claim_median_ms'][str(queue_size)] = {
                'before': round(statistics.median(samples['before']), 3),
                'after': round(statistics.median(samples['after']), 3),
            }
            if queue_size not in DRAIN_QUEUE_SIZES:
                continue
            drain_samples = {'before': [], 'after': []}
            for repeat in range(DRAIN_REPEATS):
                for variant in (('before', 'after') if repeat % 2 == 0 else ('after', 'before')):
                    database_path = temp_root / f'drain-{variant}-{queue_size}-{repeat}.sqlite3'
                    create_database(database_path, routes, queue_size)
                    claim = claim_notification_before if variant == 'before' else storage.claim_notification
                    elapsed, _ = drain_queue(claim, database_path, queue_size)
                    drain_samples[variant].append(elapsed)
            report['whole_queue_median_seconds'][str(queue_size)] = {
                variant: round(statistics.median(values), 3)
                for variant, values in drain_samples.items()
            }
    return report


if __name__ == '__main__':
    print(json.dumps(run(), ensure_ascii=False, indent=2))
