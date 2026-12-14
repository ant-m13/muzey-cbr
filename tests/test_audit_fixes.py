"""Regressions for the confirmed audit findings; no production data or network."""
import copy
import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, patch

import bot
import catalog
import storage
from test_regressions import A, B, CATALOG, KEY, SLOT, URL, DatabaseCase


class RestoreAndImportTests(unittest.TestCase):
    def test_restore_rejects_schema_8_without_awaiting_refresh_before_replace(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target = root / 'source.sqlite3', root / 'target.sqlite3'
            for path in (source, target):
                storage.initialize_database(path, root / 'absent.json', [])
            storage.set_subscriptions(target, 8, {B})
            with storage._connection(source) as connection:
                connection.execute('ALTER TABLE notification_outbox DROP COLUMN awaiting_refresh')
            source_before = source.read_bytes()
            target_before = target.read_bytes()

            with self.assertRaisesRegex(sqlite3.OperationalError, 'awaiting_refresh'):
                storage.restore_database(source, target)

            self.assertEqual(source.read_bytes(), source_before)
            self.assertEqual(target.read_bytes(), target_before)
            self.assertEqual(storage.get_subscriptions(target, 8), {B})

    def test_restore_rejects_malformed_history_slots_and_preserves_destination(self):
        invalid_rows = (
            ('initial', None, None, 'available', '[null]'),
            ('initial', None, None, 'available', '[]'),
            ('initial', None, None, 'available', '[{"date":null,"time":"14:00","seats":1}]'),
            ('initial', None, None, 'available', '[{"date":"01.01.2099","time":"25:00","seats":1}]'),
            ('initial', None, None, 'available', '[{"date":"01.01.2099","time":"14:00","seats":true}]'),
            ('initial', None, None, 'none', '[{"date":"01.01.2099","time":"14:00","seats":1}]'),
            ('change', 'available', '[{"date":"01.01.2099","time":"14:00","seats":0}]', 'none', '[]'),
        )
        for index, row in enumerate(invalid_rows):
            with self.subTest(row=row), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                source, target = root / 'source.sqlite3', root / 'target.sqlite3'
                for path in (source, target):
                    storage.initialize_database(path, root / 'absent.json', [])
                storage.set_subscriptions(target, 8, {B})
                with storage._connection(source) as connection:
                    connection.execute(
                        """INSERT INTO availability_history
                            (event_id, detected_at, status_key, mode, record_type, previous_state,
                            previous_slots_json, new_state, new_slots_json, search_text)
                            VALUES (?, ?, ?, 'group', ?, ?, ?, ?, ?, '')""",
                        (f'event-{index}', '2026-12-12T00:00:00+00:00', KEY,
                         row[0], row[1], row[2], row[3], row[4]),
                    )
                before = target.read_bytes()

                with self.assertRaisesRegex(ValueError, 'availability_history'):
                    storage.restore_database(source, target)

                self.assertEqual(target.read_bytes(), before)
                self.assertEqual(storage.get_subscriptions(target, 8), {B})

    def test_restore_minimal_historical_v1_then_migrate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target = root / 'v1', root / 'restored'
            with closing(sqlite3.connect(source)) as connection, connection:
                connection.executescript("""
                    CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                    INSERT INTO metadata VALUES('schema_version','1');
                    CREATE TABLE users(chat_id TEXT PRIMARY KEY,created_at TEXT NOT NULL,updated_at TEXT NOT NULL);
                    CREATE TABLE subscriptions(chat_id TEXT,excursion_key TEXT,mode TEXT,created_at TEXT,
                        PRIMARY KEY(chat_id,excursion_key,mode));
                    CREATE TABLE statuses(excursion_key TEXT,mode TEXT,payload_json TEXT,checked_at TEXT,
                        PRIMARY KEY(excursion_key,mode));
                    INSERT INTO users VALUES('7','','');
                    INSERT INTO subscriptions VALUES('7','catalog:test:a','group','');
                """)
            storage.restore_database(source, target)
            storage.initialize_database(target, root / 'absent', [])
            self.assertEqual(storage.get_subscriptions(target, 7), {A})
            with storage._connection(source) as connection:
                self.assertEqual(connection.execute("SELECT value FROM metadata WHERE key='schema_version'").fetchone()[0], '1')

    def test_restore_cli_rejects_foreign_and_future_and_restores_good_and_corrupt(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target = root / 'source.sqlite3', root / 'target.sqlite3'
            storage.initialize_database(source, root / 'absent.json', [])
            storage.set_subscriptions(source, 7, {A, B})
            storage.initialize_database(target, root / 'absent.json', [])
            storage.set_subscriptions(target, 8, {B})
            foreign = root / 'foreign.sqlite3'
            with closing(sqlite3.connect(foreign)) as connection:
                connection.execute('CREATE TABLE unrelated (id INTEGER)')
                connection.commit()
            future = root / 'future.sqlite3'
            storage.backup_database(source, future)
            with storage._connection(future) as connection:
                connection.execute("UPDATE metadata SET value='999' WHERE key='schema_version'")
            command = [sys.executable, storage.__file__, 'restore']
            for candidate in (foreign, future):
                before = target.read_bytes()
                response = subprocess.run(command + [str(candidate), str(target), '--offline'], capture_output=True, timeout=10)
                self.assertNotEqual(response.returncode, 0, response.stdout)
                self.assertEqual(target.read_bytes(), before)
                self.assertEqual(storage.get_subscriptions(target, 8), {B})
            for corrupt in (False, True):
                if corrupt:
                    target.write_bytes(b'broken database')
                    for suffix in ('-wal', '-shm'):
                        target.with_name(target.name + suffix).write_bytes(suffix.encode())
                response = subprocess.run(command + [str(source), str(target), '--offline'], capture_output=True, timeout=10)
                self.assertEqual(response.returncode, 0, response.stderr)
                storage.initialize_database(target, root / 'absent.json', [])
                self.assertEqual(storage.get_subscriptions(target, 7), {A, B})
            raw = next(path for path in root.glob('target.sqlite3.before-restore-*.raw')
                       if path.read_bytes() == b'broken database')
            self.assertEqual(Path(str(raw) + '-wal').read_bytes(), b'-wal')
            self.assertEqual(Path(str(raw) + '-shm').read_bytes(), b'-shm')

    def test_restore_replace_failure_keeps_previous_recoverable(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target = root / 'source', root / 'target'
            for path, chat in ((source, 1), (target, 2)):
                storage.initialize_database(path, root / 'absent', [])
                storage.set_subscriptions(path, chat, {A})
            original = Path.replace
            def failing(path, destination):
                if destination == target:
                    raise OSError('replacement failed')
                return original(path, destination)
            with patch.object(Path, 'replace', failing), self.assertRaisesRegex(OSError, 'replacement failed'):
                storage.restore_database(source, target)
            self.assertEqual(storage.get_subscriptions(target, 2), {A})
            backups = [p for p in root.glob('target.before-restore-*') if not p.name.endswith('.raw')]
            self.assertEqual(len(backups), 1)
            self.assertEqual(storage.get_subscriptions(backups[0], 2), {A})

    def test_restore_preparation_disk_error_preserves_destination(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target = root / 'source', root / 'target'
            for path in (source, target):
                storage.initialize_database(path, root / 'absent', [])
            storage.set_subscriptions(target, 3, {B})
            before = target.read_bytes()
            backup = storage.backup_database
            def failing(path, destination):
                if path == target:
                    raise sqlite3.OperationalError('database or disk is full')
                return backup(path, destination)
            with patch.object(storage, 'backup_database', side_effect=failing), self.assertRaisesRegex(sqlite3.OperationalError, 'disk is full'):
                storage.restore_database(source, target)
            self.assertEqual(target.read_bytes(), before)
            self.assertEqual(storage.get_subscriptions(target, 3), {B})

    def test_restore_cli_rejects_bad_status_and_outbox_json_without_touching_target(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target = root / 'source.sqlite3', root / 'target.sqlite3'
            for path in (source, target):
                storage.initialize_database(path, root / 'absent', [])
            storage.set_subscriptions(target, 8, {B})
            with storage._connection(source) as connection:
                connection.execute("INSERT INTO statuses VALUES (?, ?, ?, ?)",
                                   ('catalog:test:a', 'group', '{broken', ''))
            self._assert_restore_cli_rejected(source, target, root)
            with storage._connection(source) as connection:
                connection.execute('DELETE FROM statuses')
                connection.execute("""INSERT INTO notification_outbox
                    (event_id, chat_id, payload_json, created_at, kind, version, expires_at)
                    VALUES ('bad', '7', '{broken', '', 'legacy', '', 9999999999)""")
            self._assert_restore_cli_rejected(source, target, root)
            self.assertEqual(storage.get_subscriptions(target, 8), {B})

    def test_restore_accepts_pending_availability_without_delivery_time_html(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target = root / 'source.sqlite3', root / 'target.sqlite3'
            for path in (source, target):
                storage.initialize_database(path, root / 'absent', [])
            storage.save_statuses(source, {KEY: {'state': 'available', 'slots': [SLOT], 'checked_at': ''}})
            with storage._connection(source) as connection:
                connection.execute("""INSERT INTO notification_outbox
                    (event_id, chat_id, payload_json, created_at, kind, version, expires_at, status_key)
                    VALUES ('availability', '7', ?, '', 'availability', 'v1', ?, ?)""",
                                   (json.dumps({'method': 'sendRichMessage', 'chat_id': '7'}),
                                    time.time() + 600, KEY))
            response = subprocess.run([sys.executable, storage.__file__, 'restore', str(source), str(target), '--offline'],
                                      capture_output=True, timeout=10)
            self.assertEqual(response.returncode, 0, response.stderr)
            restored = storage.get_statuses(target)
            self.assertEqual(restored[KEY]['slots'], [SLOT])

    def _assert_restore_cli_rejected(self, source, target, root):
        before = target.read_bytes()
        response = subprocess.run([sys.executable, storage.__file__, 'restore', str(source), str(target), '--offline'],
                                  capture_output=True, timeout=10)
        self.assertNotEqual(response.returncode, 0, response.stdout)
        self.assertIn(b'statuses[' if b'statuses[' in response.stderr else b'notification_outbox[', response.stderr)
        self.assertEqual(target.read_bytes(), before)

    def test_bad_legacy_records_are_rejected_then_repaired_and_imported(self):
        invalid_values = [
            {'subscribers': {'7': ['A|group', 'B|bad']}},
            {'statuses': {'A|group': {'state': 'available', 'slots': [{'date': '01.01.2099', 'time': '14:00'}]}}},
        ]
        for invalid in invalid_values:
            with self.subTest(invalid=invalid), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                state, database = root / 'state.json', root / 'bot.sqlite3'
                state.write_text(json.dumps(invalid), encoding='utf-8')
                with self.assertRaisesRegex(ValueError, r'(subscribers|statuses)'):
                    storage.initialize_database(database, state, [])
                self.assertTrue(state.exists())
                with storage._connection(database) as connection:
                    self.assertIsNone(connection.execute(
                        "SELECT 1 FROM metadata WHERE key='legacy_state_imported'"
                    ).fetchone())
                    self.assertEqual(connection.execute('SELECT COUNT(*) FROM subscriptions').fetchone()[0], 0)
                fixed = {'subscribers': {'7': [A]}, 'statuses': {
                    KEY: {'state': 'available', 'slots': [SLOT], 'checked_at': ''}
                }}
                state.write_text(json.dumps(fixed), encoding='utf-8')
                storage.initialize_database(database, state, [])
                self.assertEqual(storage.get_subscriptions(database, 7), {A})
                restored = storage.get_statuses(database)
                self.assertIn(KEY, restored)
                bot.CATALOG = copy.deepcopy(CATALOG)
                self.assertIn('14:00', bot.status_table(restored, {A}))

    def test_legacy_invalid_types_retry_same_database_and_no_duplicates(self):
        invalid = [('subscribers', []), ('subscribers', None), ('subscribers', 'bad'),
                   ('subscribers', {'1': 'bad'}), ('statuses', []), ('statuses', None),
                   ('statuses', {'bad': []})]
        for field, value in invalid:
            with self.subTest(field=field, value=value), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                state, db = root / 'state.json', root / 'bot.sqlite3'
                state.write_text(json.dumps({field: value}), encoding='utf-8')
                with self.assertRaisesRegex(ValueError, field):
                    storage.initialize_database(db, state, [A])
                self.assertTrue(state.exists())
                with storage._connection(db) as connection:
                    self.assertIsNone(connection.execute("SELECT 1 FROM metadata WHERE key='legacy_state_imported'").fetchone())
                state.write_text(json.dumps({'chat_id': 17}), encoding='utf-8')
                storage.initialize_database(db, state, [A])
                self.assertFalse(state.exists())
                self.assertEqual(storage.get_subscriptions(db, 17), {A})
                storage.initialize_database(db, state, [B])
                with storage._connection(db) as connection:
                    self.assertEqual(connection.execute('SELECT COUNT(*) FROM subscriptions').fetchone()[0], 1)
                    self.assertEqual(connection.execute("SELECT value FROM metadata WHERE key='legacy_state_imported'").fetchone()[0], '1')

    def test_valid_empty_legacy(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = root / 'state.json'
            state.write_text('{"subscribers": {}, "statuses": {}}', encoding='utf-8')
            result = storage.initialize_database(root / 'db', state, [])
            self.assertEqual(result['users'], 0)
            self.assertFalse(state.exists())

    def test_import_and_restore_reject_non_integer_seats_and_accept_positive_integer(self):
        for seats in ('3', 'bad', True, 0, -1):
            with self.subTest(seats=seats), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                state, db = root / 'state.json', root / 'db.sqlite3'
                state.write_text(json.dumps({'subscribers': {'7': [A]}, 'statuses': {
                    KEY: {'state': 'available', 'slots': [{**SLOT, 'seats': seats}]}
                }}), encoding='utf-8')
                with self.assertRaisesRegex(ValueError, 'seats'):
                    storage.initialize_database(db, state, [])
                self.assertTrue(state.exists())
                self.assertEqual(storage.get_subscriptions(db, 7), set())
                source = root / 'source.sqlite3'
                storage.initialize_database(source, root / 'absent', [])
                storage.save_statuses(source, {KEY: {'state': 'available', 'slots': [SLOT]}})
                with storage._connection(source) as connection:
                    connection.execute('UPDATE statuses SET payload_json = ?', (json.dumps(
                        {'state': 'available', 'slots': [{**SLOT, 'seats': seats}]}, ensure_ascii=False),))
                storage.set_subscriptions(db, 8, {B})
                before = db.read_bytes()
                response = subprocess.run([sys.executable, storage.__file__, 'restore', str(source), str(db), '--offline'],
                                          capture_output=True, timeout=10)
                self.assertNotEqual(response.returncode, 0)
                self.assertEqual(db.read_bytes(), before)
                self.assertEqual(storage.get_subscriptions(db, 8), {B})

    def test_restore_nullable_retry_epoch_starts_scheduler(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target = root / 'source.sqlite3', root / 'target.sqlite3'
            storage.initialize_database(source, root / 'absent', [])
            storage.save_statuses(source, {KEY: {'state': 'none', 'slots': [], 'retry_after_epoch': None}})
            storage.restore_database(source, target)
            bot.CATALOG = copy.deepcopy(CATALOG)
            bot.SITE_RETRY_AFTER.clear()
            with patch.object(bot, 'DATABASE_FILE', target), patch.object(bot, 'DATABASE_READY', True), \
                    patch.object(bot.time, 'time', return_value=1000), \
                    patch.object(bot, '_start_site_queue_workers'), \
                    patch.object(bot.SITE_CHECK_REQUESTED, 'wait', side_effect=RuntimeError('scheduler reached wait')):
                with self.assertRaisesRegex(RuntimeError, 'scheduler reached wait'):
                    bot.site_availability_loop(bot.load_state())
                self.assertIsNone(bot.storage.get_statuses(target)[KEY].get('retry_after_epoch'))

    def test_queue_four_simultaneous_workers_enforce_fast_fairness(self):
        route_queue = bot.RouteQueue()
        start = threading.Barrier(5)
        got = []
        original_get = route_queue._get
        def capture_issued():
            item = original_get()
            got.append(item[2]['url'])
            return item
        route_queue._get = capture_issued
        for index in range(4):
            route_queue.put((0, index, {'url': f'fast-{index}'}, 0, 30, {}))
        route_queue.put((1, 4, {'url': 'ordinary'}, 900, 900, {}))
        def worker():
            start.wait()
            route_queue.get()
        workers = [threading.Thread(target=worker) for _ in range(4)]
        for worker_thread in workers:
            worker_thread.start()
        start.wait()
        for worker_thread in workers:
            worker_thread.join(timeout=3)
        self.assertEqual(got[3], 'ordinary')


class SchedulerAuditTests(DatabaseCase):
    def run_workers(self, count):
        original_get = bot.SITE_ROUTE_QUEUE.get
        completed = []
        check_errors = []
        def get():
            if len(completed) >= count:
                raise RuntimeError('fixture done')
            return original_get(block=False)
        def check(*args):
            try:
                route, minimum, state, expected, metric_mode = args
                if metric_mode not in ('fast', 'ordinary'):
                    raise AssertionError(f'Unexpected metric mode: {metric_mode}')
            except Exception as error:
                check_errors.append(error)
                raise
            completed.append((route['url'], minimum, expected, metric_mode))
            return 'none'
        with patch.object(bot.SITE_ROUTE_QUEUE, 'get', side_effect=get), patch.object(bot, '_check_site_route', side_effect=check):
            with self.assertRaisesRegex(RuntimeError, 'fixture done'):
                bot._site_queue_worker()
        self.assertFalse(check_errors, f'_check_site_route fixture failed: {check_errors!r}')
        self.assertEqual(len(completed), count, 'worker stopped before checking every queued route')
        return completed

    def routes(self, count):
        return [{**self.route, 'url': URL + f'?{i}', 'subscription_keys': {f'key:{i}|group'}} for i in range(count)]

    def test_fast_schedule_is_initialized_before_outbox_delivery(self):
        routes = [self.route]
        watch_time = bot.second_tuesday(2026, 12).replace(hour=11)
        with patch.object(bot, 'is_watch_time', return_value=True):
            bot.initialize_fast_route_schedule(routes, watch_time)
        self.assertEqual(bot.SITE_FAST_URLS, {URL})
        self.assertEqual(bot.route_refresh_interval(URL, watch_time.timestamp()), bot.SITE_FAST_REFRESH_SECONDS)

    def test_mass_schedule_and_window_open_promote_last_route(self):
        for prequeue in (False, True):
            with self.subTest(prequeue=prequeue), patch.object(bot.time, 'monotonic', return_value=1000), patch.object(bot.time, 'time', return_value=1000):
                bot.SITE_ROUTE_QUEUE = bot.RouteQueue()
                bot.SITE_SCHEDULED.clear()
                routes = self.routes(368)
                if prequeue:
                    bot.schedule_due_routes(routes, self.state, False, set())
                bot.schedule_due_routes(routes, self.state, True, routes[-1]['subscription_keys'])
                completed = self.run_workers(368)
                self.assertEqual(completed[0], (
                    routes[-1]['url'], bot.SITE_FAST_REFRESH_SECONDS, bot.SITE_FAST_REFRESH_SECONDS, 'fast'
                ))
                self.assertTrue(all(item[3] == 'ordinary' for item in completed[1:]))
                self.assertEqual(len({item[0] for item in completed}), 368)
                self.assertEqual([item[0] for item in completed[1:]], [route['url'] for route in routes[:-1]])

    def test_promoted_mass_queue_advances_one_live_ordinary_route_after_three_fast(self):
        routes = self.routes(368)
        selected = set().union(*(route['subscription_keys'] for route in routes[:367]))
        with patch.object(bot.time, 'monotonic', return_value=1000), patch.object(bot.time, 'time', return_value=1000):
            bot.SITE_ROUTE_QUEUE = bot.RouteQueue()
            bot.SITE_SCHEDULED.clear()
            bot.schedule_due_routes(routes, self.state, False, set())
            bot.schedule_due_routes(routes, self.state, True, selected)
            completed = self.run_workers(368)
        self.assertEqual([item[0] for item in completed[:3]], [route['url'] for route in routes[:3]])
        self.assertEqual(completed[3][0], routes[-1]['url'])
        self.assertEqual(len({item[0] for item in completed}), 368)

    def test_one_fast_route_keeps_fast_start_ahead_of_367_ordinary_routes(self):
        routes = self.routes(368)
        with patch.object(bot.time, 'monotonic', return_value=1000), patch.object(bot.time, 'time', return_value=1000):
            bot.SITE_ROUTE_QUEUE = bot.RouteQueue()
            bot.SITE_SCHEDULED.clear()
            bot.schedule_due_routes(routes, self.state, False, set())
            bot.schedule_due_routes(routes, self.state, True, routes[0]['subscription_keys'])
            completed = self.run_workers(368)
        self.assertEqual(completed[0][0], routes[0]['url'])
        self.assertEqual(completed[0][3], 'fast')
        self.assertEqual(len({item[0] for item in completed}), 368)

    def test_ordinary_routes_advance_with_continuously_due_fast_tasks(self):
        routes = self.routes(18)
        selected = set().union(*(route['subscription_keys'] for route in routes[:6]))
        completed = []
        for cycle in range(12):
            with patch.object(bot.time, 'monotonic', return_value=1000 + cycle * 30), patch.object(bot.time, 'time', return_value=1000 + cycle * 30):
                # Ordinary backlog stays queued; fast routes become due every cycle.
                bot.schedule_due_routes(routes[:6] if cycle else routes, self.state, True, selected)
                completed.extend(self.run_workers(4))
        ordinary = {route['url'] for route in routes[6:]}
        self.assertTrue(ordinary <= {item[0] for item in completed})
        self.assertTrue(all(any(item[0] in ordinary for item in completed[i:i + 4]) for i in range(0, 48, 4)))

    def test_last_unsubscribe_uses_ordinary_interval_and_http_pauses_apply_to_manual(self):
        with patch.object(bot.time, 'monotonic', return_value=1000):
            bot.SITE_LAST_CHECKED[URL] = 1000 - bot.SITE_FAST_REFRESH_SECONDS - 1
            ordinary_interval = bot.configured_site_interval()
            bot.schedule_due_routes([self.route], self.state, True, {A})
            bot.schedule_due_routes([self.route], self.state, True, set())
            self.assertEqual(self.run_workers(1), [(URL, ordinary_interval, ordinary_interval, 'fast')])
        for code in (429, 503):
            with self.subTest(code=code), patch.object(bot.time, 'monotonic', return_value=2000), \
                    patch.object(bot, 'fetch_page', return_value=(('', 'group'), {'state': 'error', 'http_status': code, 'retry_after': 60})) as fetch:
                bot.SITE_RETRY_AFTER.clear()
                self.assertEqual(bot._check_site_route(self.route, 0, self.state, 30), 'error')
                self.assertEqual(bot.SITE_RETRY_AFTER[URL], 2060)
                self.assertEqual(bot._check_site_route(self.route, 0, self.state, 30), 'skipped')
                self.assertEqual(fetch.call_count, 1)


class NotificationAuditTests(DatabaseCase):
    def test_availability_change_during_render_cancels_stale_message(self):
        self.enqueue()
        original_render = bot.status_table
        changed = False

        def render_then_change(*args, **kwargs):
            nonlocal changed
            message = original_render(*args, **kwargs)
            if not changed:
                changed = True
                self.scan({'state': 'none', 'slots': []})
            return message

        with patch.object(bot, 'status_table', side_effect=render_then_change), \
                patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_channel_change_during_render_cancels_without_redirect(self):
        payload = {'state': 'available', 'slots': [SLOT], 'checked_epoch': time.time()}
        message = {'method': 'sendRichMessage', 'chat_id': '-old', 'message': ''}
        original_channel = bot.TELEGRAM_ADMIN_CHANNEL_ID
        with patch.object(bot, 'TELEGRAM_ADMIN_CHANNEL_ID', '-old'):
            storage.save_status_and_enqueue(self.db, KEY, payload, 'channel-event', set(),
                                            lambda *args: {}, admin_channel_messages={'-old': message})
        original_render = bot.status_table

        def render_then_change_channel(*args, **kwargs):
            result = original_render(*args, **kwargs)
            bot.TELEGRAM_ADMIN_CHANNEL_ID = '-new'
            return result

        try:
            with patch.object(bot, 'status_table', side_effect=render_then_change_channel), \
                    patch.object(bot, 'send_rich_message') as send:
                self.assertTrue(bot.deliver_one_notification())
            send.assert_not_called()
            self.assertEqual(self.rows()[0]['state'], 'cancelled')
        finally:
            bot.TELEGRAM_ADMIN_CHANNEL_ID = original_channel

    def test_unsubscribe_during_render_prevents_stale_personal_digest(self):
        self.set_distinct_urls()
        self.scan({'state': 'available', 'slots': [SLOT]})
        original_render = bot._build_availability_digest_pages
        changed = False

        def render_then_unsubscribe(notification, recipient):
            nonlocal changed
            message = original_render(notification, recipient)
            if not changed:
                changed = True
                storage.set_subscriptions(self.db, 1, {B})
            return message

        with patch.object(bot, '_build_availability_digest_pages', side_effect=render_then_unsubscribe) as renderer, \
                patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')
        self.assertEqual(renderer.call_count, 2)

    def test_closed_unrelated_route_is_not_added_to_changed_route_digest(self):
        self.set_distinct_urls()
        b_route = bot.catalog_booking_routes()[1]
        b_slot = {'date': '01.01.2099', 'time': '15:00', 'seats': 9}
        storage.save_statuses(self.db, {
            b_route['status_key']: {'state': 'available', 'slots': [b_slot], 'checked_epoch': time.time()}
        })
        self.scan({'state': 'available', 'slots': [SLOT]})
        with patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        send.assert_called_once()
        self.assertIn('Первая', send.call_args.args[1])
        self.assertNotIn('Вторая', send.call_args.args[1])
        self.assertNotIn('15:00', send.call_args.args[1])

    def test_stale_unrelated_route_does_not_block_digest_for_fresh_changed_route(self):
        self.set_distinct_urls()
        b_route = bot.catalog_booking_routes()[1]
        storage.save_statuses(self.db, {
            b_route['status_key']: {
                'state': 'available', 'slots': [SLOT], 'checked_epoch': time.time() - 86400,
            }
        })
        self.scan({'state': 'available', 'slots': [SLOT]})
        expires_at = self.rows()[0]['expires_at']

        with patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())

        send.assert_called_once()
        self.assertIn('Первая', send.call_args.args[1])
        self.assertNotIn('15:00', send.call_args.args[1])
        row = self.rows()[0]
        self.assertEqual(row['state'], 'sent')
        self.assertEqual(row['expires_at'], expires_at)

    def test_layout_change_during_render_rebuilds_latest_format(self):
        storage.set_subscriptions(self.db, 1, {A, B}, status_layout='table')
        self.scan({'state': 'available', 'slots': [SLOT]})
        original_render = bot._build_availability_digest_pages
        render_count = 0
        changed = False

        def render_then_change_layout(notification, recipient):
            nonlocal changed, render_count
            pages = original_render(notification, recipient)
            render_count += 1
            if not changed:
                changed = True
                storage.set_subscriptions(self.db, 1, {A, B}, status_layout='vertical')
            return pages

        with patch.object(bot, '_build_availability_digest_pages', side_effect=render_then_change_layout), \
                patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())

        send.assert_not_called()
        self.assertEqual(render_count, 2)
        self.assertEqual(self.rows()[0]['state'], 'pending')
        with storage._connection(self.db) as connection:
            connection.execute(
                'UPDATE notification_outbox SET available_at = ? WHERE state = ?',
                (time.time() - 1, 'pending'),
            )
        with patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        send.assert_called_once()
        self.assertIn('<h3>', send.call_args.args[1])
        self.assertNotIn('<table', send.call_args.args[1])

    def test_repeated_summary_changes_defer_with_original_expiry(self):
        self.set_distinct_urls()
        b_route = bot.catalog_booking_routes()[1]
        b_slot = {'date': '01.01.2099', 'time': '15:00', 'seats': 9}
        storage.save_statuses(self.db, {
            b_route['status_key']: {'state': 'available', 'slots': [b_slot], 'checked_epoch': time.time()}
        })
        self.scan({'state': 'available', 'slots': [SLOT]})
        expires_at = self.rows()[0]['expires_at']
        original_render = bot._build_availability_digest_pages
        render_count = 0

        def render_then_change_route(notification, recipient):
            nonlocal render_count
            message = original_render(notification, recipient)
            render_count += 1
            if render_count == 1:
                changed_slot = {**SLOT, 'seats': 6}
                storage.save_statuses(self.db, {
                    self.route['status_key']: {
                        'state': 'available', 'slots': [changed_slot],
                        'last_availability': {'state': 'available', 'slots': [changed_slot]},
                        'checked_epoch': time.time(), 'last_success_epoch': time.time(),
                    }
                })
            return message

        with patch.object(bot, '_build_availability_digest_pages', side_effect=render_then_change_route) as renderer, \
                patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())

        send.assert_not_called()
        self.assertEqual(renderer.call_count, 2)
        self.assertEqual(self.rows()[0]['state'], 'pending')
        self.assertEqual(self.rows()[0]['expires_at'], expires_at)

    def test_late_429_after_stop_keeps_cancelled_event_and_pauses_new_delivery(self):
        self.enqueue()
        update = {'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/stop'}}

        def stop_then_429(chat_id, message):
            with patch.object(bot, 'show_subscription_panel'):
                bot.handle_update({}, update, 9001)
            raise bot.TelegramAPIError('sendMessage', 429, 'pause', {'retry_after': 500})

        with patch.object(bot, 'send_message', side_effect=stop_then_429):
            self.assertTrue(bot.deliver_one_notification())

        cancelled = self.rows()[0]
        self.assertEqual(cancelled['state'], 'cancelled')
        self.assertTrue(cancelled['finished_at'])
        self.assertFalse(cancelled['sent_at'])
        with storage._connection(self.db) as connection:
            cooldown_until = connection.execute(
                'SELECT until_epoch FROM chat_cooldowns WHERE chat_id = ?', ('1',)
            ).fetchone()['until_epoch']

        storage.set_subscriptions(self.db, 1, {A})
        self.enqueue(event='after-stop', slots=[{**SLOT, 'seats': 4}])
        storage.initialize_database(self.db, self.root / 'state.json', [])
        self.assertEqual(self.rows()[0]['state'], 'cancelled')
        self.assertIsNone(storage.claim_notification(self.db, cooldown_until - 0.01))
        claimed = storage.claim_notification(self.db, cooldown_until + 0.01)
        self.assertIsNotNone(claimed)
        self.assertEqual(self.rows()[1]['event_id'], 'after-stop')

    def test_late_timeout_cannot_reopen_cancelled_notification(self):
        self.enqueue()
        update = {'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/stop'}}

        def stop_then_timeout(chat_id, message):
            with patch.object(bot, 'show_subscription_panel'):
                bot.handle_update({}, update, 9003)
            raise urllib.error.URLError('timeout')

        with patch.object(bot, 'send_message', side_effect=stop_then_timeout):
            self.assertTrue(bot.deliver_one_notification())

        row = self.rows()[0]
        self.assertEqual(row['state'], 'cancelled')
        self.assertTrue(row['finished_at'])

    def test_late_5xx_after_monitoring_error_opt_out_stays_cancelled(self):
        storage.set_monitoring_error_notifications(self.db, 1, True)
        self.enqueue(state='error', event=None, error_event='incident')

        def opt_out_then_503(chat_id, message):
            storage.set_monitoring_error_notifications(self.db, 1, False)
            raise bot.TelegramAPIError('sendMessage', 503, 'temporary failure')

        with patch.object(bot, 'send_message', side_effect=opt_out_then_503):
            self.assertTrue(bot.deliver_one_notification())

        self.assertEqual(self.rows()[0]['state'], 'cancelled')
        self.assertTrue(self.rows()[0]['finished_at'])

    def test_late_429_after_delete_me_does_not_recreate_user_or_cooldown(self):
        self.enqueue()
        calls = 0

        def delete_then_429(chat_id, message):
            nonlocal calls
            if calls == 0:
                calls += 1
                update = {'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/delete_me'}}
                bot.handle_update({}, update, 9002)
                raise bot.TelegramAPIError('sendMessage', 429, 'pause', {'retry_after': 500})

        with patch.object(bot, 'send_message', side_effect=delete_then_429):
            self.assertTrue(bot.deliver_one_notification())

        self.assertEqual(self.rows(), [])
        self.assertEqual(storage.get_subscriptions(self.db, 1), set())
        with storage._connection(self.db) as connection:
            self.assertIsNone(connection.execute('SELECT 1 FROM users WHERE chat_id = ?', ('1',)).fetchone())
            self.assertIsNone(
                connection.execute('SELECT 1 FROM chat_cooldowns WHERE chat_id = ?', ('1',)).fetchone()
            )

    def test_retry_after_unsubscribe_cancels_old_event_before_resubscribe(self):
        payload = {'state': 'available', 'slots': [SLOT], 'checked_epoch': time.time()}

        def message(chat, selections):
            return {'method': 'sendRichMessage', 'chat_id': chat}

        storage.save_status_and_enqueue(self.db, KEY, payload, 'retry-event', {A}, message)
        notification_id = storage.claim_notification(self.db, time.time())['id']
        storage.retry_notification(self.db, notification_id, 1, '429', 500)
        storage.set_subscriptions(self.db, 1, {B})
        self.assertEqual(self.rows()[0]['state'], 'cancelled')
        storage.set_subscriptions(self.db, 1, {A})
        with patch.object(bot, 'send_rich_message') as send:
            self.assertFalse(bot.deliver_one_notification())
        send.assert_not_called()

    def test_successful_refresh_racing_with_defer_keeps_notification_ready(self):
        self.enqueue()
        bot.SITE_FAST_URLS.add(URL)
        statuses = storage.get_statuses(self.db)
        statuses[KEY]['last_success_epoch'] = time.time() - 125
        statuses[KEY]['checked_epoch'] = time.time() - 125
        storage.save_statuses(self.db, statuses)
        original_defer = storage.defer_notification_until_refresh

        def refresh_then_defer(*args, **kwargs):
            self.scan({'state': 'available', 'slots': [SLOT]})
            return original_defer(*args, **kwargs)

        with patch.object(storage, 'defer_notification_until_refresh', side_effect=refresh_then_defer), \
                patch.object(bot, '_request_priority_site_check') as request_check, \
                patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            self.assertEqual(storage.notification_refresh_status_keys(self.db), set())
            request_check.assert_not_called()
            self.assertTrue(bot.deliver_one_notification())
        send.assert_called_once()

    def test_startup_fast_schedule_defers_a_125_second_snapshot(self):
        self.enqueue()
        statuses = storage.get_statuses(self.db)
        statuses[KEY].update(
            last_success_epoch=time.time() - 125,
            checked_epoch=time.time() - 125,
            completed_epoch=time.time() - 125,
        )
        storage.save_statuses(self.db, statuses)
        with patch.object(bot, 'is_watch_time', return_value=True):
            bot.initialize_fast_route_schedule([self.route])
        with patch.object(bot, '_request_priority_site_check') as request_check, \
                patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        request_check.assert_called_once_with(URL)
        send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'pending')
        self.assertEqual(storage.notification_refresh_status_keys(self.db), {KEY})

    def test_error_notification_requires_route_in_current_catalog(self):
        for kind in ('user_error', 'admin_error'):
            with self.subTest(kind=kind):
                if kind == 'user_error':
                    storage.set_monitoring_error_notifications(self.db, 1, True)
                    self.enqueue(state='error', event=None, error_event='error-event')
                else:
                    self.enqueue(state='error', event=None, error_event='error-event', admins={
                        '99': {'method': 'sendMessage', 'chat_id': '99', 'message': 'Ошибка'},
                    })
                bot.CATALOG = {'updated_at': '2026-12-12', 'cities': [
                    {'code': 'test', 'name': 'Тестовый город', 'excursion_count': 0, 'excursions': []},
                ]}
                admins = {'99'} if kind == 'admin_error' else set()
                with patch.object(bot, 'ADMIN_IDS', admins), patch.object(bot, 'send_message') as send:
                    self.assertTrue(bot.deliver_one_notification())
                send.assert_not_called()
                self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_user_error_requires_overlap_with_current_route_subscriptions(self):
        storage.set_monitoring_error_notifications(self.db, 1, True)
        payload = {'state': 'error', 'slots': [], 'detail': 'Временная ошибка'}
        storage.save_status_and_enqueue(
            self.db, KEY, payload, None, {A}, lambda *args: {}, error_event_id='error-event',
            error_message_factory=lambda chat, selections: {
                'method': 'sendMessage', 'chat_id': chat, 'message': 'Ошибка',
            },
        )
        updated_catalog = copy.deepcopy(bot.CATALOG)
        updated_catalog['cities'][0]['excursions'] = [updated_catalog['cities'][0]['excursions'][1]]
        bot.CATALOG = updated_catalog
        with patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_disabling_error_notifications_cancels_pending_user_error(self):
        storage.set_monitoring_error_notifications(self.db, 1, True)
        self.enqueue(state='error', event=None, error_event='error-event')
        self.assertEqual(self.rows()[0]['kind'], 'user_error')
        storage.set_monitoring_error_notifications(self.db, 1, False)
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_finish_failure_keeps_ready_unhealthy_until_expired_lease_is_recovered(self):
        self.enqueue()
        server = bot.BoundedHTTPServer(('127.0.0.1', 0), bot.StatusRequestHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        now = time.time()
        alive = Mock()
        alive.is_alive.return_value = True
        ready_url = f'http://127.0.0.1:{server.server_port}/readyz'
        with patch.object(bot, 'DATABASE_READY', True), patch.object(bot, 'SITE_QUEUE_THREADS', [alive] * 4), \
                patch.object(bot, 'OUTBOX_THREAD', alive), patch.object(bot, 'OUTBOX_HEARTBEAT', now), \
                patch.dict(bot.SCHEDULER, state='running', heartbeat_epoch=now, last_scan_epoch=now), \
                patch.dict(bot.TELEGRAM_POLL, state='running', last_success_epoch=now), \
                patch.object(bot.time, 'time', return_value=now), patch.object(bot, 'send_message') as send:
            with patch.object(storage, 'finish_notification', side_effect=sqlite3.OperationalError('commit failed')):
                with self.assertRaisesRegex(sqlite3.OperationalError, 'commit failed'):
                    bot.deliver_one_notification()
            self.assertEqual(self.rows()[0]['state'], 'processing')
            for _ in range(2):
                with self.assertRaises(urllib.error.HTTPError) as caught:
                    urllib.request.urlopen(ready_url)
                self.assertEqual(caught.exception.code, 503)
                caught.exception.close()
            self.assertFalse(bot.deliver_one_notification())
            self.assertFalse(bot.STORAGE_HEALTH['ok'])
            with patch.object(bot.time, 'time', return_value=now + 61):
                self.assertTrue(bot.deliver_one_notification())
            with urllib.request.urlopen(ready_url) as response:
                self.assertEqual(response.status, 200)
            self.assertEqual(self.rows()[0]['state'], 'sent')
            self.assertTrue(self.rows()[0]['sent_at'])
            self.assertEqual(send.call_count, 2)

    def test_removed_excursion_is_visible_in_status_and_miniapp(self):
        deleted = 'catalog:retired:old-excursion'
        storage.set_subscriptions(self.db, 1, {deleted + '|group', A})
        bot.CATALOG = copy.deepcopy(CATALOG)
        table = bot.status_table(storage.get_statuses(self.db), {deleted + '|group', A})
        self.assertIn(deleted, table)
        self.assertIn('Подписка приостановлена', table)
        self.assertNotIn('booking', table)
        payload = bot.miniapp_catalog_payload('1')
        self.assertIn(deleted + '|group', payload['subscriptions'])
        retired = next(item for item in payload['excursions'] if item['key'] == deleted)
        self.assertEqual(retired['paused_modes'], ['group'])

    def set_distinct_urls(self):
        bot.CATALOG = copy.deepcopy(CATALOG)
        bot.CATALOG['cities'][0]['excursions'][1]['reservation_urls']['group'] = URL + '?b'
        self.route = bot.catalog_booking_routes()[0]
        storage.set_subscriptions(self.db, 2, {B})
        b_route = bot.catalog_booking_routes()[1]
        storage.save_statuses(self.db, {b_route['status_key']: {'state': 'none', 'slots': [], 'checked_epoch': time.time()}})
        self.state = bot.load_state()

    def test_real_outbox_full_summary_and_renderer_outside_transaction(self):
        self.set_distinct_urls()
        original_transaction = storage._transaction
        original_render = bot._build_availability_digest_pages
        active = []
        from contextlib import contextmanager
        @contextmanager
        def transaction(connection):
            with original_transaction(connection):
                active.append(True)
                try:
                    yield connection
                finally:
                    active.pop()
        def render(notification, recipient):
            self.assertFalse(active, 'HTML renderer inside write transaction')
            return original_render(notification, recipient)
        with patch.object(storage, '_transaction', transaction), patch.object(
                bot, '_build_availability_digest_pages', side_effect=render) as renderer:
            self.scan({'state': 'available', 'slots': [SLOT]})
            renderer.assert_not_called()
            with patch.object(bot, 'send_rich_message') as send:
                self.assertTrue(bot.deliver_one_notification())
                self.assertFalse(bot.deliver_one_notification())
                send.assert_called_once()
                self.assertEqual(send.call_args.args[0], '1')
                message = send.call_args.args[1]
                self.assertIn('Первая', message)
                self.assertNotIn('Вторая', message)
                self.assertIn('01.01.2099 · 14:00', message)
                self.assertIn('Впервые обнаружено · сейчас 3 места', message)
                self.assertEqual(message.count('Впервые обнаружено ·'), 1)
            self.assertEqual(renderer.call_count, 2)

    def test_subscription_changes_before_delivery(self):
        self.set_distinct_urls()
        storage.set_subscriptions(self.db, 1, {A})
        self.scan({'state': 'available', 'slots': [SLOT]})
        storage.set_subscriptions(self.db, 1, {A, B})
        with patch.object(bot, 'send_rich_message') as send:
            bot.deliver_one_notification()
            self.assertIn('Первая', send.call_args.args[1])
            self.assertNotIn('Вторая', send.call_args.args[1])
        self.scan({'state': 'available', 'slots': [{**SLOT, 'seats': 4}]})
        storage.set_subscriptions(self.db, 1, {B})
        with patch.object(bot, 'send_rich_message') as send:
            self.assertFalse(bot.deliver_one_notification())
            send.assert_not_called()

    def test_event_replaced_after_claim_is_cancelled_and_only_latest_is_sent(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        original_claim = storage.claim_notification
        changed = False
        def claim_then_change(*args, **kwargs):
            nonlocal changed
            notification = original_claim(*args, **kwargs)
            if notification is not None and not changed:
                changed = True
                self.scan({'state': 'none', 'slots': []})
            return notification
        with patch.object(storage, 'claim_notification', side_effect=claim_then_change), \
                patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            self.assertTrue(bot.deliver_one_notification())
            self.assertFalse(bot.deliver_one_notification())
        send.assert_called_once()
        self.assertIn('01.01.2099 · 14:00', send.call_args.args[1])
        self.assertIn('🔴 Мест больше нет · было 3 места', send.call_args.args[1])
        rows = self.rows()
        self.assertEqual([row['state'] for row in rows], ['cancelled', 'sent'])
        self.assertTrue(rows[1]['sent_at'])

    def test_full_disk_throttle_sticky_readiness_and_automatic_recovery(self):
        server = bot.BoundedHTTPServer(('127.0.0.1', 0), bot.StatusRequestHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        ready_url = f'http://127.0.0.1:{server.server_port}/readyz'
        now = time.time()
        alive = Mock()
        alive.is_alive.return_value = True
        result = (('', 'group'), {'state': 'available', 'slots': [SLOT]})
        with patch.object(bot, 'DATABASE_READY', True), patch.object(bot, 'SITE_QUEUE_THREADS', [alive] * 4), \
                patch.object(bot, 'OUTBOX_THREAD', alive), patch.object(bot, 'OUTBOX_HEARTBEAT', now), \
                patch.dict(bot.SCHEDULER, state='running', heartbeat_epoch=now, last_scan_epoch=now), \
                patch.dict(bot.TELEGRAM_POLL, state='running', last_success_epoch=now), \
                patch.object(bot.time, 'time', return_value=now), patch.object(bot, 'fetch_page', return_value=result) as fetch:
            with patch.object(bot.time, 'monotonic', return_value=1000), \
                    patch.object(storage, 'save_status_and_enqueue', side_effect=sqlite3.OperationalError('database or disk is full')):
                self.assertEqual(bot._check_site_route(self.route, 30, self.state, 30), 'error')
            self.assertEqual(self.state['statuses'], {})
            self.assertEqual(storage.get_statuses(self.db), {})
            self.assertEqual(self.rows(), [])
            with patch.object(bot.time, 'monotonic', return_value=1001):
                self.assertEqual(bot._check_site_route(self.route, 30, self.state, 30), 'skipped')
            self.assertEqual(fetch.call_count, 1)
            storage.ensure_user(self.db, 99)
            self.assertFalse(bot.deliver_one_notification())
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(ready_url)
            self.assertEqual(caught.exception.code, 503)
            caught.exception.close()
            with patch.object(bot.time, 'monotonic', return_value=1031):
                self.assertEqual(bot._check_site_route(self.route, 30, self.state, 30), 'available')
            self.assertEqual(len(self.rows()), 1)
            self.assertEqual(storage.get_statuses(self.db), self.state['statuses'])
            with patch.object(storage, 'get_statuses', wraps=storage.get_statuses) as read:
                with urllib.request.urlopen(ready_url) as response:
                    self.assertEqual(response.status, 200)
                self.assertEqual(read.call_count, 1)
            with patch.object(bot, 'send_rich_message') as send:
                self.assertTrue(bot.deliver_one_notification())
                self.assertFalse(bot.deliver_one_notification())
                send.assert_called_once()

    def test_outbox_claim_error_keeps_ready_unhealthy_until_handler_recovers(self):
        self.enqueue()
        server = bot.BoundedHTTPServer(('127.0.0.1', 0), bot.StatusRequestHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        now = time.time()
        alive = Mock()
        alive.is_alive.return_value = True
        with patch.object(bot, 'DATABASE_READY', True), patch.object(bot, 'SITE_QUEUE_THREADS', [alive] * 4), \
                patch.object(bot, 'OUTBOX_THREAD', alive), patch.object(bot, 'OUTBOX_HEARTBEAT', now), \
                patch.dict(bot.SCHEDULER, state='running', heartbeat_epoch=now, last_scan_epoch=now), \
                patch.dict(bot.TELEGRAM_POLL, state='running', last_success_epoch=now), \
                patch.object(bot.time, 'time', return_value=now), \
                patch.object(storage, 'claim_notification', side_effect=[sqlite3.OperationalError('database is locked'),
                                                                          storage.claim_notification(self.db, now)]), \
                patch.object(bot, 'send_message') as send:
            with self.assertRaisesRegex(sqlite3.OperationalError, 'database is locked'):
                bot.deliver_one_notification()
            ready_url = f'http://127.0.0.1:{server.server_port}/readyz'
            for _ in range(2):
                with self.assertRaises(urllib.error.HTTPError) as caught:
                    urllib.request.urlopen(ready_url)
                self.assertEqual(caught.exception.code, 503)
                caught.exception.close()
            self.assertTrue(bot.deliver_one_notification())
            with urllib.request.urlopen(ready_url) as response:
                self.assertEqual(response.status, 200)
            self.assertEqual([row['state'] for row in self.rows()], ['sent'])
            self.assertTrue(self.rows()[0]['sent_at'])
            send.assert_called_once()


class ApiAuditTests(DatabaseCase):
    def test_first_failure_and_unknown_flow_through_sqlite_http_and_telegram(self):
        server = bot.BoundedHTTPServer(('127.0.0.1', 0), bot.StatusRequestHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        for result, api_state, telegram_label in (
            ({'state': 'error', 'detail': 'Сбой сети'}, 'error', 'Ошибка проверки'),
            ({'state': 'unknown', 'detail': 'Формат не распознан'}, 'unknown', 'Не распознано'),
        ):
            with self.subTest(state=api_state):
                with storage._connection(self.db) as connection:
                    connection.execute('DELETE FROM statuses')
                self.state = {'statuses': {}}
                bot.SITE_LAST_CHECKED.clear()
                with patch.object(bot, 'fetch_page', return_value=((KEY.rsplit('|', 1)[0], 'group'), result)):
                    self.assertEqual(bot._check_site_route(self.route, 0, self.state, 900), api_state)
                with urllib.request.urlopen(f'http://127.0.0.1:{server.server_port}/api/status?all=1') as response:
                    payload = json.load(response)
                view = payload['cities'][0]['excursions'][0]['availability']['group']
                self.assertEqual(view['state'], api_state)
                self.assertFalse(view['stale'])
                with patch.object(bot, 'send_rich_message') as send:
                    bot.handle_update({}, {'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/status'}})
                self.assertIn(telegram_label, send.call_args.args[1])
                self.assertNotIn('Данные устарели', send.call_args.args[1])

    def test_first_errors_are_not_stale_but_expired_success_is(self):
        now = time.time()
        for result, expected in (({'state': 'error', 'last_attempt_epoch': now}, False),
                                 ({'state': 'unknown', 'last_attempt_epoch': now}, False),
                                 ({'state': 'none', 'last_success_epoch': now - bot.STATUS_STALE_SECONDS - 1}, True)):
            with self.subTest(result=result):
                view = bot.route_status_view(result, now=now)
                self.assertEqual(view['stale'], expected)
                self.assertEqual(view['state'], result['state'])

    def test_suspended_branch_stays_in_status_but_digest_lists_only_changed_route(self):
        bot.CATALOG = {'updated_at': '2026-12-09T00:00:00+00:00', 'cities': [
            {'code': 'paused', 'name': 'Приостановлен', 'suspended': True, 'excursion_count': 1,
             'excursions': [{'id': 'a', 'name': 'Приостановленная', 'reservation_urls': {'group': URL}}]},
            {'code': 'active', 'name': 'Действующий', 'excursion_count': 1,
             'excursions': [{'id': 'b', 'name': 'Действующая', 'reservation_urls': {'group': URL + '?b'}}]},
        ]}
        # Routes exclude paused branches, so only the active route is scheduled.
        active = bot.catalog_booking_routes()[0]
        paused_key = bot.site_status_key(URL, 'group')
        paused_selection, active_selection = 'catalog:paused:a|group', 'catalog:active:b|group'
        storage.set_subscriptions(self.db, 1, {paused_selection, active_selection})
        storage.save_statuses(self.db, {
            paused_key: {'state': 'available', 'slots': [SLOT], 'checked_epoch': time.time()},
            active['status_key']: {'state': 'none', 'slots': [], 'checked_epoch': time.time()},
        })
        self.route = active
        self.state = bot.load_state()
        with patch.object(bot, 'send_rich_message') as send:
            bot.handle_update({}, {'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/status'}})
            self.assertIn('Временно не проводится', send.call_args.args[1])
            self.assertNotIn(URL, send.call_args.args[1])
            self.scan({'state': 'available', 'slots': [SLOT]})
            bot.deliver_one_notification()
        digest = send.call_args.args[1]
        self.assertIn('Действующая', digest)
        self.assertIn('01.01.2099 · 14:00', digest)
        self.assertIn('🟢 Новый сеанс · 3 места', digest)
        self.assertIn(URL + '?b', digest)
        self.assertNotIn('Приостановленная', digest)
    def test_single_request_uses_one_clock_and_preserves_source_slot(self):
        start = bot.datetime(2099, 1, 1, 14, tzinfo=bot.MOSCOW).timestamp()
        storage.save_statuses(self.db, {KEY: {'state': 'available', 'slots': [SLOT], 'checked_epoch': start - 60}})
        with patch.object(bot.time, 'time', side_effect=[start - 1]) as clock:
            before = bot.web_all_status_payload(compact=True)
            self.assertEqual(clock.call_count, 1)
        with patch.object(bot.time, 'time', side_effect=[start]) as clock:
            after = bot.web_all_status_payload(compact=True)
            self.assertEqual(clock.call_count, 1)
        self.assertEqual(len(before['cities'][0]['excursions']), 2)
        self.assertEqual(len(after['cities'][0]['excursions']), 2)
        self.assertEqual(
            after['cities'][0]['excursions'][0]['availability']['group']['slots'], [SLOT]
        )

    def test_one_view_per_unique_route_shared_by_rows_and_coverage(self):
        storage.save_statuses(self.db, {KEY: {'state': 'available', 'slots': [SLOT], 'checked_epoch': time.time()}})
        with patch.object(bot, 'route_status_view', wraps=bot.route_status_view) as view:
            response = bot.web_all_status_payload(compact=True)
            self.assertEqual(sum(call.args[0].get('state') == 'available' for call in view.call_args_list), 1)
        self.assertEqual(response['coverage']['total_routes'], 1)
        self.assertEqual(len(response['cities'][0]['excursions']), 2)

    def test_pending_unknown_error_none_no_route_and_suspended(self):
        for state in ('pending', 'unknown', 'error', 'none', 'no_route', 'unmonitored'):
            with self.subTest(state=state):
                bot.CATALOG = copy.deepcopy(CATALOG)
                storage.save_statuses(self.db, {})
                with storage._connection(self.db) as connection:
                    connection.execute('DELETE FROM statuses')
                if state in ('unknown', 'error', 'none'):
                    storage.save_statuses(self.db, {KEY: {'state': state, 'checked_epoch': time.time(), 'slots': []}})
                if state == 'no_route':
                    for item in bot.CATALOG['cities'][0]['excursions']:
                        item['reservation_urls'] = {}
                if state == 'unmonitored':
                    bot.CATALOG['cities'][0]['suspended'] = True
                response = bot.web_all_status_payload()
                self.assertEqual(response['cities'][0]['excursions'][0]['availability']['group']['state'], state)
                self.assertEqual(response['coverage']['total_routes'], 0 if state in ('no_route', 'unmonitored') else 1)
                self.assertEqual(response['coverage']['checked_routes'], int(state in ('unknown', 'error', 'none')))
                self.assertEqual(response['coverage']['problem_routes'], int(state in ('pending', 'unknown', 'error')))


class CatalogAuditTests(unittest.TestCase):
    def test_catalog_validation_checks_types_and_allows_optional_fields(self):
        self.assertEqual(catalog.validate_catalog(copy.deepcopy(CATALOG))['active_route_count'], 1)
        no_links = copy.deepcopy(CATALOG)
        del no_links['cities'][0]['excursions'][0]['reservation_urls']
        self.assertEqual(catalog.validate_catalog(no_links)['active_route_count'], 1)
        suspended = copy.deepcopy(CATALOG)
        suspended['cities'][0]['suspended'] = True
        self.assertEqual(catalog.validate_catalog(suspended)['active_route_count'], 0)
        invalid_candidates = []
        for field, value in (
            ('target_audience', '5-8 классы'),
            ('target_audience', ['5-8 классы', None]),
            ('id', 1),
            ('name', 7),
        ):
            candidate = copy.deepcopy(CATALOG)
            candidate['cities'][0]['excursions'][0][field] = value
            invalid_candidates.append(candidate)
        candidate = copy.deepcopy(CATALOG)
        candidate['cities'][0]['code'] = 7
        invalid_candidates.append(candidate)
        candidate = copy.deepcopy(CATALOG)
        candidate['cities'][0]['name'] = ['Тестовый город']
        invalid_candidates.append(candidate)
        candidate = copy.deepcopy(CATALOG)
        candidate['cities'][0]['suspended'] = 'false'
        invalid_candidates.append(candidate)
        for candidate in invalid_candidates:
            with self.subTest(candidate=candidate), self.assertRaises(ValueError):
                catalog.validate_catalog(candidate)

    def test_catalog_diff_rejects_total_route_loss_and_reports_city_url_change(self):
        missing_routes = copy.deepcopy(CATALOG)
        for excursion in missing_routes['cities'][0]['excursions']:
            excursion['reservation_urls'] = {}
        with self.assertRaisesRegex(ValueError, 'потерял все рабочие маршруты'):
            catalog.catalog_diff(CATALOG, missing_routes)

        changed_url = copy.deepcopy(CATALOG)
        changed_url['cities'][0]['excursions'][0]['reservation_urls']['group'] = (
            'https://museum.cbr.ru/excursions/replacement/reservation-group/'
        )
        report = catalog.catalog_diff(CATALOG, changed_url)
        self.assertEqual(report['active_route_count'], {'before': 1, 'after': 2})
        self.assertEqual(report['cities']['test']['added_routes'], [
            {'mode': 'group', 'url': 'https://museum.cbr.ru/excursions/replacement/reservation-group/'}
        ])
        self.assertEqual(report['cities']['test']['removed_routes'], [])

    def test_concurrent_publications_leave_a_matching_report_and_candidate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report, candidate = root / 'report.json', root / 'candidate.json'
            first_at_replace = threading.Event()
            allow_first = threading.Event()
            original_replace = Path.replace
            entered = False
            def paused_replace(path, destination):
                nonlocal entered
                if destination == report and not entered:
                    entered = True
                    first_at_replace.set()
                    self.assertTrue(allow_first.wait(5))
                return original_replace(path, destination)
            first = [(report, b'report-a'), (candidate, b'candidate-a')]
            second = [(report, b'report-b'), (candidate, b'candidate-b')]
            with patch.object(Path, 'replace', paused_replace):
                thread_a = threading.Thread(target=catalog._publish_artifacts, args=(first,))
                thread_b = threading.Thread(target=catalog._publish_artifacts, args=(second,))
                thread_a.start()
                self.assertTrue(first_at_replace.wait(5))
                thread_b.start()
                time.sleep(0.1)
                self.assertTrue(thread_b.is_alive())
                allow_first.set()
                thread_a.join(5)
                thread_b.join(5)
            self.assertFalse(thread_a.is_alive())
            self.assertFalse(thread_b.is_alive())
            pair = (report.read_bytes(), candidate.read_bytes())
            self.assertIn(pair, ((b'report-a', b'candidate-a'), (b'report-b', b'candidate-b')))

    def test_overlapping_publications_serialize_shared_report_with_different_outputs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            report, output_a, output_b = [root / name for name in ('report.json', 'output-a.json', 'output-b.json')]
            first_at_replace = threading.Event()
            second_started = threading.Event()
            second_at_replace = threading.Event()
            allow_first = threading.Event()
            original_replace = Path.replace
            entered = False

            def paused_replace(path, destination):
                nonlocal entered
                if destination == report and not entered:
                    entered = True
                    first_at_replace.set()
                    self.assertTrue(allow_first.wait(5))
                elif destination == report and path.read_bytes() == b'report-b':
                    second_at_replace.set()
                return original_replace(path, destination)

            first = [(report, b'report-a'), (output_a, b'output-a')]
            second = [(report, b'report-b'), (output_b, b'output-b')]

            def publish_second():
                second_started.set()
                catalog._publish_artifacts(second)

            with patch.object(Path, 'replace', paused_replace):
                thread_a = threading.Thread(target=catalog._publish_artifacts, args=(first,))
                thread_b = threading.Thread(target=publish_second)
                thread_a.start()
                self.assertTrue(first_at_replace.wait(5))
                thread_b.start()
                self.assertTrue(second_started.wait(5))
                self.assertFalse(second_at_replace.wait(0.1))
                allow_first.set()
                thread_a.join(5)
                thread_b.join(5)

            self.assertFalse(thread_a.is_alive())
            self.assertFalse(thread_b.is_alive())
            self.assertTrue(second_at_replace.is_set())
            self.assertEqual(report.read_bytes(), b'report-b')
            self.assertEqual(output_a.read_bytes(), b'output-a')
            self.assertEqual(output_b.read_bytes(), b'output-b')

    def test_cli_protects_main_and_collisions_and_invalid_candidate_preserve_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            shutil.copy2(catalog.__file__, root / 'catalog.py')
            main, compare, candidate, output, report = [root / name for name in ('catalog.json', 'compare.json', 'input.json', 'output.json', 'report.json')]
            for path in (main, compare, candidate, output):
                path.write_text(json.dumps(CATALOG), encoding='utf-8')
            report.write_text('old report', encoding='utf-8')
            def run(args):
                paths = [path for path in root.iterdir() if path.is_file()]
                before = {path: path.read_bytes() for path in paths}
                response = subprocess.run([sys.executable, str(root / 'catalog.py'), '--input', str(candidate),
                                           '--compare', str(compare), '--report', str(report), *args], capture_output=True, timeout=10)
                self.assertNotEqual(response.returncode, 0, response.stdout)
                self.assertEqual({path: path.read_bytes() for path in paths}, before)
            run(['--output', str(main)])
            alias = root / 'main-link.json'
            alias.hardlink_to(main)
            run(['--output', str(alias)])
            run(['--output', str(output), '--report', str(candidate)])
            run(['--output', str(compare)])
            invalid = copy.deepcopy(CATALOG)
            del invalid['cities'][0]['excursion_count']
            candidate.write_text(json.dumps(invalid), encoding='utf-8')
            run(['--output', str(output)])
            invalid = copy.deepcopy(CATALOG)
            invalid['cities'][0]['excursions'][0]['target_audience'] = '5-8 классы'
            candidate.write_text(json.dumps(invalid), encoding='utf-8')
            run(['--output', str(output)])
            invalid = copy.deepcopy(CATALOG)
            for item in invalid['cities'][0]['excursions']:
                item['reservation_urls'] = {}
            candidate.write_text(json.dumps(invalid), encoding='utf-8')
            run(['--output', str(output)])

    def test_candidate_and_report_publish_together_and_roll_back_second_replace_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            compare, source, output, report = [root / name for name in
                                                ('compare.json', 'input.json', 'output.json', 'report.json')]
            compare.write_text(json.dumps(CATALOG), encoding='utf-8')
            source.write_text(json.dumps(CATALOG), encoding='utf-8')
            report.write_bytes(b'old report')
            original_report = report.read_bytes()
            original_replace = Path.replace
            replaced = 0
            def failing_second_replace(path, destination):
                nonlocal replaced
                if destination in (report, output):
                    replaced += 1
                    if replaced == 2:
                        raise OSError('injected second replacement failure')
                return original_replace(path, destination)
            with patch.object(sys, 'argv', ['catalog.py', '--input', str(source), '--compare', str(compare),
                                            '--output', str(output), '--report', str(report)]), \
                    patch.object(Path, 'replace', failing_second_replace), \
                    self.assertRaisesRegex(OSError, 'second replacement'):
                catalog.main()
            self.assertEqual(report.read_bytes(), original_report)
            self.assertFalse(output.exists())
            self.assertEqual(sorted(path.name for path in root.iterdir() if not path.name.endswith('.lock')),
                             ['compare.json', 'input.json', 'report.json'])

            blocked_parent = root / 'not-a-directory'
            blocked_parent.write_text('file', encoding='utf-8')
            with patch.object(sys, 'argv', ['catalog.py', '--input', str(source), '--compare', str(compare),
                                            '--output', str(blocked_parent / 'candidate.json'), '--report', str(report)]), \
                    self.assertRaises(OSError):
                catalog.main()
            self.assertEqual(report.read_bytes(), original_report)
            self.assertFalse(any(path.name.endswith(('.tmp', '.bak')) for path in root.iterdir()))

            with patch.object(sys, 'argv', ['catalog.py', '--input', str(source), '--compare', str(compare),
                                            '--output', str(output), '--report', str(report)]):
                catalog.main()
            self.assertTrue(output.exists())
            self.assertTrue(json.loads(report.read_text(encoding='utf-8'))['changed'] == {})
            self.assertFalse(any(path.name.endswith(('.tmp', '.bak')) for path in root.iterdir()))
