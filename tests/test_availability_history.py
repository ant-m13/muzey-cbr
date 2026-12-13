import copy
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlencode
from unittest.mock import patch
from urllib.request import urlopen

import bot
import storage


URL = 'https://museum.cbr.ru/excursions/test/reservation-group/'
KEY = bot.site_status_key(URL, 'group')
SLOT = {'date': '01.01.2099', 'time': '14:00', 'seats': 3}
OTHER_SLOT = {'date': '02.01.2099', 'time': '15:00', 'seats': 2}
CATALOG = {'updated_at': '2026-12-12T00:00:00+00:00', 'cities': [
    {'code': 'test', 'name': 'Нижний Новгород', 'excursion_count': 2, 'excursions': [
        {'id': 'first', 'name': 'Первая экскурсия', 'description_url': 'https://museum.cbr.ru/first/',
         'reservation_urls': {'group': URL}},
        {'id': 'second', 'name': 'Вторая экскурсия', 'description_url': 'https://museum.cbr.ru/second/',
         'reservation_urls': {'group': URL}},
    ]},
]}


class AvailabilityHistoryTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.root = Path(self.temporary_directory.name)
        self.database = self.root / 'bot.sqlite3'
        storage.initialize_database(self.database, self.root / 'state.json', [])
        self.catalog = copy.deepcopy(CATALOG)
        patches = (
            patch.object(bot, 'DATABASE_FILE', self.database),
            patch.object(bot, 'CATALOG', self.catalog),
            patch.object(bot, 'ADMIN_IDS', set()),
            patch.object(bot, 'TELEGRAM_ADMIN_CHANNEL_ID', ''),
        )
        for mock in patches:
            mock.start()
            self.addCleanup(mock.stop)
        bot.SITE_LAST_CHECKED.clear()
        bot.SITE_LAST_ATTEMPT_EPOCH.clear()
        bot.SITE_RETRY_AFTER.clear()
        bot.SITE_FAILURE_COUNTS.clear()
        bot.SITE_IN_PROGRESS.clear()
        bot.SITE_ACTIVE_SINCE.clear()
        self.route = bot.catalog_booking_routes(self.catalog)[0]
        self.state = {'statuses': storage.get_statuses(self.database)}

    def scan(self, result):
        with patch.object(bot, 'fetch_page', return_value=(None, result)):
            return bot._check_site_route(self.route, 0, self.state, 900)

    def history(self, **filters):
        return storage.get_availability_history(self.database, **filters)

    def test_change_is_stored_without_telegram_channel_or_recipients(self):
        self.assertEqual(self.scan({'state': 'available', 'slots': [SLOT]}), 'available')
        self.assertEqual(len(self.history()['events']), 1)
        with storage._connection(self.database) as connection:
            self.assertEqual(connection.execute('SELECT COUNT(*) FROM notification_outbox').fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT COUNT(*) FROM availability_history').fetchone()[0], 1)

    def test_history_rolls_back_with_status_when_notification_creation_fails(self):
        selection = next(iter(self.route['subscription_keys']))
        storage.set_subscriptions(self.database, 321, {selection})
        payload = {
            'state': 'available', 'slots': [SLOT],
            'last_availability': {'state': 'available', 'slots': [SLOT]},
            'checked_at': 'test', 'checked_epoch': time.time(),
        }

        def fail_message(_chat_id, _selections):
            raise RuntimeError('injected message creation failure')

        with self.assertRaisesRegex(RuntimeError, 'message creation failure'):
            storage.save_status_and_enqueue(
                self.database,
                KEY,
                payload,
                'atomic-history-event',
                {selection},
                fail_message,
                history_associations=bot.availability_history_associations(self.route),
            )

        self.assertEqual(storage.get_statuses(self.database), {})
        with storage._connection(self.database) as connection:
            self.assertEqual(connection.execute('SELECT COUNT(*) FROM availability_history').fetchone()[0], 0)
            self.assertEqual(connection.execute('SELECT COUNT(*) FROM notification_outbox').fetchone()[0], 0)

    def test_unchanged_results_and_monitoring_errors_do_not_create_history(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        self.scan({'state': 'available', 'slots': [SLOT]})
        for _ in range(bot.MONITORING_ERROR_NOTIFICATION_THRESHOLD):
            self.scan({'state': 'error', 'detail': 'temporary network error'})
        self.scan({'state': 'unknown', 'detail': 'unknown result'})
        self.assertEqual(len(self.history()['events']), 1)

    def test_snapshots_and_shared_city_excursion_associations_are_preserved(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        self.scan({'state': 'none', 'slots': []})

        events = self.history()['events']
        self.assertEqual(len(events), 2)
        newest, initial = events
        self.assertEqual(newest['status_key'], KEY)
        self.assertEqual(newest['mode'], 'group')
        self.assertEqual(newest['previous_state'], 'available')
        self.assertEqual(newest['previous_slots'], [SLOT])
        self.assertEqual(newest['new_state'], 'none')
        self.assertEqual(newest['new_slots'], [])
        self.assertEqual(initial['record_type'], 'initial')
        self.assertIsNone(initial['previous_state'])
        self.assertIsNone(initial['previous_slots'])
        self.assertEqual(initial['new_state'], 'available')
        self.assertEqual(initial['new_slots'], [SLOT])
        self.assertEqual({item['city_name'] for item in initial['associations']}, {'Нижний Новгород'})
        self.assertEqual({item['city_tag'] for item in initial['associations']}, {'#Нижний_Новгород'})
        self.assertEqual(
            {item['excursion_name'] for item in initial['associations']},
            {'Первая экскурсия', 'Вторая экскурсия'},
        )

    def test_city_hashtag_search_pagination_and_city_filter_use_sqlite(self):
        self.catalog = copy.deepcopy(self.catalog)
        self.catalog['cities'].append({
            'code': 'test-neighbor', 'name': 'Нижний Новгородский', 'excursion_count': 1,
            'excursions': [{
                'id': 'neighbor', 'name': 'Соседняя экскурсия',
                'description_url': 'https://museum.cbr.ru/neighbor/',
                'reservation_urls': {'group': URL},
            }],
        })
        bot.CATALOG = self.catalog
        self.route = bot.catalog_booking_routes(self.catalog)[0]
        self.scan({'state': 'available', 'slots': [SLOT]})
        self.scan({'state': 'available', 'slots': [OTHER_SLOT]})
        self.scan({'state': 'none', 'slots': []})
        self.scan({'state': 'available', 'slots': [SLOT]})

        first_page = self.history(limit=2)
        second_page = self.history(limit=2, offset=first_page['next_offset'])
        self.assertEqual(len(first_page['events']), 2)
        self.assertTrue(first_page['has_more'])
        self.assertIsNone(second_page['next_offset'])
        self.assertFalse(second_page['has_more'])
        self.assertFalse(
            {event['event_id'] for event in first_page['events']}
            & {event['event_id'] for event in second_page['events']}
        )
        self.assertEqual(len(self.history(city='test')['events']), 4)
        self.assertEqual(len(self.history(city='test-neighbor')['events']), 4)
        self.assertEqual(len(self.history(city='Нижний Новгород')['events']), 4)
        self.assertEqual(len(self.history(city='Нижний Новгородский')['events']), 4)
        self.assertEqual(len(self.history(city='Нижний Новгород')['events']), 4)
        self.assertEqual(len(self.history(query='#Нижний_Новгород')['events']), 4)
        self.assertEqual(len(self.history(query='вторая экскурсия')['events']), 4)
        self.assertEqual(self.history()['cities'][0]['city_tag'], '#Нижний_Новгород')

        ungrouped_page = self.history(limit=2, include_cities=False)
        self.assertNotIn('cities', ungrouped_page)
        self.assertEqual(
            {key: value for key, value in first_page.items() if key != 'cities'},
            ungrouped_page,
        )
        ungrouped_next_page = self.history(
            limit=2,
            cursor=(first_page['next_cursor']['detected_at'], first_page['next_cursor']['event_id']),
            include_cities=False,
        )
        self.assertEqual(
            [event['event_id'] for event in second_page['events']],
            [event['event_id'] for event in ungrouped_next_page['events']],
        )
        self.assertEqual(second_page['next_cursor'], ungrouped_next_page['next_cursor'])

    def test_cursor_pagination_ignores_newer_insertions_and_breaks_timestamp_ties(self):
        def insert_history(event_id, detected_at):
            with storage._connection(self.database) as connection, storage._transaction(connection):
                connection.execute(
                    """INSERT INTO availability_history
                    (event_id, detected_at, status_key, mode, record_type, previous_state,
                     previous_slots_json, new_state, new_slots_json, search_text)
                    VALUES (?, ?, ?, 'group', 'initial', NULL, NULL, 'available', '[]', 'fixture')""",
                    (event_id, detected_at, KEY),
                )

        same_time = '2026-01-01T10:00:00.000000+00:00'
        insert_history('1', same_time)
        insert_history('2', same_time)
        insert_history('3', '2026-01-01T11:00:00.000000+00:00')
        first_page = self.history(limit=2)
        self.assertEqual([event['event_id'] for event in first_page['events']], ['3', '2'])
        self.assertEqual(first_page['next_cursor'], {
            'detected_at': same_time, 'event_id': '2',
        })

        insert_history('4', '2026-01-01T12:00:00.000000+00:00')
        cursor = first_page['next_cursor']
        next_page = self.history(limit=2, cursor=(cursor['detected_at'], cursor['event_id']))
        self.assertEqual([event['event_id'] for event in next_page['events']], ['1'])
        self.assertIsNone(next_page['next_cursor'])

        legacy_page = self.history(limit=2, offset=2)
        self.assertEqual([event['event_id'] for event in legacy_page['events']], ['2', '1'])

    def test_retention_removes_only_expired_history_and_keeps_statuses_and_pending_outbox(self):
        now = time.time()
        associations = bot.availability_history_associations(self.route)

        def save(event_id, checked_epoch, slots):
            payload = {
                'state': 'available', 'slots': slots,
                'last_availability': {'state': 'available', 'slots': slots},
                'checked_at': 'test', 'checked_epoch': checked_epoch,
            }
            storage.save_status_and_enqueue(
                self.database, KEY, payload, event_id, set(), lambda _chat, _selected: {},
                history_associations=associations,
            )

        save('expired-history-event', now - 35 * 86400, [SLOT])
        save('retained-history-event', now - 25 * 86400, [OTHER_SLOT])
        status_before = storage.get_statuses(self.database)
        with storage._connection(self.database) as connection, storage._transaction(connection):
            connection.execute(
                """INSERT INTO notification_outbox
                (event_id, chat_id, payload_json, state, created_at)
                VALUES ('pending-event', '123', ?, 'pending', ?)""",
                (json.dumps({'method': 'sendMessage', 'chat_id': '123', 'message': 'pending'}),
                 datetime.now(timezone.utc).isoformat()),
            )

        removed = storage.cleanup_database(self.database, now, availability_history_days=30)

        self.assertEqual(removed['outbox'], 0)
        self.assertEqual(removed['processed_updates'], 0)
        self.assertEqual([event['event_id'] for event in self.history()['events']], ['retained-history-event'])
        self.assertEqual(storage.get_statuses(self.database), status_before)
        with storage._connection(self.database) as connection:
            self.assertEqual(
                connection.execute("SELECT state FROM notification_outbox WHERE event_id = 'pending-event'").fetchone()[0],
                'pending',
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM availability_history_associations WHERE event_id = 'expired-history-event'"
                ).fetchone()[0],
                0,
            )

    def test_v6_migration_and_history_backup_restore(self):
        with storage._connection(self.database) as connection, storage._transaction(connection):
            connection.execute('DROP TABLE availability_history_associations')
            connection.execute('DROP TABLE availability_history')
            connection.execute("UPDATE metadata SET value = '6' WHERE key = 'schema_version'")
        old_backup = self.root / 'v6.sqlite3'
        storage.backup_database(self.database, old_backup)
        old_restored = self.root / 'v6-restored.sqlite3'
        storage.restore_database(old_backup, old_restored)
        storage.initialize_database(old_restored, self.root / 'missing.json', [])
        storage.initialize_database(self.database, self.root / 'missing.json', [])
        with storage._connection(old_restored) as connection:
            self.assertEqual(connection.execute("SELECT value FROM metadata WHERE key = 'schema_version'").fetchone()[0], '10')
            self.assertIsNotNone(connection.execute("SELECT 1 FROM sqlite_master WHERE name = 'availability_history'").fetchone())

        self.scan({'state': 'available', 'slots': [SLOT]})
        expected_event_id = self.history()['events'][0]['event_id']
        backup = self.root / 'history.sqlite3'
        storage.backup_database(self.database, backup)
        restored = self.root / 'history-restored.sqlite3'
        storage.restore_database(backup, restored)
        restored_events = storage.get_availability_history(restored)['events']
        self.assertEqual(len(restored_events), 1)
        self.assertEqual(restored_events[0]['event_id'], expected_event_id)
        self.assertEqual(restored_events[0]['new_slots'], [SLOT])

    def test_changes_endpoint_and_public_page_are_served(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        self.scan({'state': 'none', 'slots': []})
        server = ThreadingHTTPServer(('127.0.0.1', 0), bot.StatusRequestHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        def stop_server():
            server.shutdown()
            thread.join(timeout=2)
            server.server_close()
        self.addCleanup(stop_server)
        base_url = f'http://127.0.0.1:{server.server_port}'
        with urlopen(f'{base_url}/api/changes?q=%23%D0%9D%D0%B8%D0%B6%D0%BD%D0%B8%D0%B9_%D0%9D%D0%BE%D0%B2%D0%B3%D0%BE%D1%80%D0%BE%D0%B4') as response:
            payload = json.loads(response.read())
        self.assertEqual(len(payload['events']), 2)
        self.assertNotIn('cities', payload)
        self.assertEqual(
            payload,
            self.history(query='#Нижний_Новгород', include_cities=False),
        )
        first_page = storage.get_availability_history(self.database, limit=1)
        cursor_query = urlencode({
            'limit': 1,
            'cursor_detected_at': first_page['next_cursor']['detected_at'],
            'cursor_event_id': first_page['next_cursor']['event_id'],
        })
        with urlopen(f'{base_url}/api/changes?{cursor_query}') as response:
            next_page = json.loads(response.read())
        self.assertEqual(len(next_page['events']), 1)
        self.assertNotIn('cities', next_page)
        self.assertNotEqual(next_page['events'][0]['event_id'], first_page['events'][0]['event_id'])
        with urlopen(f'{base_url}/changes') as response:
            page = response.read().decode('utf-8')
        self.assertIn('История изменений', page)
        self.assertIn('обнаруженные сайтом во время проверок', page)
        self.assertNotIn('не подтверждает, что уведомление было отправлено', page)

    def test_invalid_retention_setting_uses_default_without_stopping_startup(self):
        for value in ('', '0', '-1', 'invalid'):
            with self.subTest(value=value):
                environment = dict(os.environ)
                environment['AVAILABILITY_HISTORY_DAYS'] = value
                result = subprocess.run(
                    [sys.executable, '-c', 'import bot; print(f"RESULT={bot.AVAILABILITY_HISTORY_DAYS}")'],
                    cwd=Path(bot.__file__).parent,
                    env=environment,
                    capture_output=True,
                    timeout=10,
                )
                self.assertEqual(result.returncode, 0, result.stderr.decode(errors='replace'))
                self.assertIn(b'RESULT=30', result.stdout)
                self.assertIn(b'AVAILABILITY_HISTORY_DAYS', result.stdout)


if __name__ == '__main__':
    unittest.main()
