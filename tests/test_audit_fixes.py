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


class SchedulerAuditTests(DatabaseCase):
    def run_workers(self, count):
        original_get = bot.SITE_ROUTE_QUEUE.get
        completed = []
        def get():
            if len(completed) >= count:
                raise RuntimeError('fixture done')
            return original_get(block=False)
        def check(route, minimum, state, expected):
            completed.append((route['url'], minimum, expected))
            return 'none'
        with patch.object(bot.SITE_ROUTE_QUEUE, 'get', side_effect=get), patch.object(bot, '_check_site_route', side_effect=check):
            with self.assertRaisesRegex(RuntimeError, 'fixture done'):
                bot._site_queue_worker()
        return completed

    def routes(self, count):
        return [{**self.route, 'url': URL + f'?{i}', 'subscription_keys': {f'key:{i}|group'}} for i in range(count)]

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
                self.assertEqual(completed[0], (routes[-1]['url'], 30, 30))
                self.assertEqual(len({item[0] for item in completed}), 368)
                self.assertEqual([item[0] for item in completed[1:]], [route['url'] for route in routes[:-1]])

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
            bot.SITE_LAST_CHECKED[URL] = 960
            bot.schedule_due_routes([self.route], self.state, True, {A})
            bot.schedule_due_routes([self.route], self.state, True, set())
            self.assertEqual(self.run_workers(1), [(URL, 900, 900)])
        for code in (429, 503):
            with self.subTest(code=code), patch.object(bot.time, 'monotonic', return_value=2000), \
                    patch.object(bot, 'fetch_page', return_value=(('', 'group'), {'state': 'error', 'http_status': code, 'retry_after': 60})) as fetch:
                bot.SITE_RETRY_AFTER.clear()
                self.assertEqual(bot._check_site_route(self.route, 0, self.state, 30), 'error')
                self.assertEqual(bot.SITE_RETRY_AFTER[URL], 2060)
                self.assertEqual(bot._check_site_route(self.route, 0, self.state, 30), 'skipped')
                self.assertEqual(fetch.call_count, 1)


class NotificationAuditTests(DatabaseCase):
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
        original_render = bot.status_table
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
        def render(*args, **kwargs):
            self.assertFalse(active, 'HTML renderer inside write transaction')
            return original_render(*args, **kwargs)
        with patch.object(storage, '_transaction', transaction), patch.object(bot, 'status_table', side_effect=render) as renderer:
            self.scan({'state': 'available', 'slots': [SLOT]})
            renderer.assert_not_called()
            with patch.object(bot, 'send_rich_message') as send:
                self.assertTrue(bot.deliver_one_notification())
                self.assertFalse(bot.deliver_one_notification())
                send.assert_called_once()
                self.assertEqual(send.call_args.args[0], '1')
                message = send.call_args.args[1]
                self.assertIn('Первая', message)
                self.assertIn('Вторая', message)
                self.assertIn('Мест нет', message)
                self.assertEqual(message.count('Изменилось:'), 1)
            self.assertEqual(renderer.call_count, 1)

    def test_subscription_changes_before_delivery(self):
        self.set_distinct_urls()
        storage.set_subscriptions(self.db, 1, {A})
        self.scan({'state': 'available', 'slots': [SLOT]})
        storage.set_subscriptions(self.db, 1, {A, B})
        with patch.object(bot, 'send_rich_message') as send:
            bot.deliver_one_notification()
            self.assertIn('Вторая', send.call_args.args[1])
        self.scan({'state': 'available', 'slots': [{**SLOT, 'seats': 4}]})
        storage.set_subscriptions(self.db, 1, {B})
        with patch.object(bot, 'send_rich_message') as send:
            self.assertFalse(bot.deliver_one_notification())
            send.assert_not_called()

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


class ApiAuditTests(DatabaseCase):
    def test_single_request_uses_one_clock_and_next_request_expires_slot(self):
        start = bot.datetime(2099, 1, 1, 14, tzinfo=bot.MOSCOW).timestamp()
        storage.save_statuses(self.db, {KEY: {'state': 'available', 'slots': [SLOT], 'checked_epoch': start - 60}})
        with patch.object(bot.time, 'time', side_effect=[start - 1]) as clock:
            before = bot.web_all_status_payload(compact=True)
            self.assertEqual(clock.call_count, 1)
        with patch.object(bot.time, 'time', side_effect=[start]) as clock:
            after = bot.web_all_status_payload(compact=True)
            self.assertEqual(clock.call_count, 1)
        self.assertEqual(len(before['cities'][0]['excursions']), 2)
        self.assertFalse(after['cities'][0]['excursions'])

    def test_one_view_per_unique_route_shared_by_rows_and_coverage(self):
        storage.save_statuses(self.db, {KEY: {'state': 'available', 'slots': [SLOT], 'checked_epoch': time.time()}})
        with patch.object(bot, 'route_status_view', wraps=bot.route_status_view) as view, \
                patch.object(bot, 'future_slots', wraps=bot.future_slots) as future:
            response = bot.web_all_status_payload(compact=True)
            self.assertEqual(future.call_count, 1)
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
