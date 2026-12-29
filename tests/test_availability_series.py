import json
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import urlopen

import bot
import storage


NOW = datetime(2026, 12, 29, 12, tzinfo=timezone.utc).timestamp()
URL = 'https://museum.cbr.ru/test/reservation-individual/'
KEY = bot.site_status_key(URL, 'individual')
OTHER = bot.site_status_key('https://museum.cbr.ru/other/reservation-individual/', 'individual')


class AvailabilitySeriesTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.database = Path(temporary.name) / 'bot.sqlite3'
        storage.initialize_database(self.database, Path(temporary.name) / 'state.json', [])

    def event(self, at, seats, key=KEY, event_id=None, sessions=1):
        slots = [{'date': '01.01.2099', 'time': f'{hour:02d}:00', 'seats': seats}
                 for hour in range(sessions)] if seats else []
        with storage._connection(self.database) as connection:
            connection.execute(
                """INSERT INTO availability_history
                (event_id, detected_at, status_key, mode, record_type, previous_state,
                 previous_slots_json, new_state, new_slots_json, search_text)
                VALUES (?, ?, ?, 'individual', 'initial', NULL, NULL, ?, ?, '')""",
                (event_id or f'{key}-{at}', datetime.fromtimestamp(at, timezone.utc).isoformat(timespec='microseconds'),
                 key, 'available' if seats else 'none', json.dumps(slots)),
            )

    def series(self, keys=None, days=7, retention_days=90):
        return storage.get_availability_series(self.database, keys or {KEY}, days, retention_days, NOW)

    def test_baseline_changes_and_closure_are_steps(self):
        self.event(NOW - 8 * 86400, 9)
        self.event(NOW - 3 * 86400, 4)
        self.event(NOW - 1 * 86400, 0)
        result = self.series()
        self.assertEqual([point['seats'] for point in result['points']], [9, 4, 0, 0])
        self.assertEqual([point['sessions'] for point in result['points']], [1, 1, 0, 0])
        self.assertEqual(result['points'][0]['at'], NOW - 7 * 86400)
        self.assertEqual(result['points'][-1]['at'], NOW)

    def test_no_history_is_unknown_and_partial_sum_reports_coverage(self):
        empty = self.series()
        self.assertTrue(all(point['seats'] is None for point in empty['points']))
        self.event(NOW - 86400, 3)
        result = self.series({KEY, OTHER})
        self.assertIsNone(result['points'][0]['seats'])
        self.assertEqual(result['points'][1]['seats'], 3)
        self.assertEqual(result['points'][1]['known_routes'], 1)
        self.assertEqual(result['total_routes'], 2)

    def test_simultaneous_events_do_not_create_artificial_peaks(self):
        self.event(NOW - 8 * 86400, 10)
        self.event(NOW - 8 * 86400, 0, OTHER)
        self.event(NOW - 86400, 10, OTHER)
        self.event(NOW - 86400, 0)
        points = self.series({KEY, OTHER})['points']
        self.assertTrue(all(point['seats'] == 10 for point in points))

    def test_unchanged_snapshot_is_only_known_from_its_check_time(self):
        storage.save_statuses(self.database, {KEY: {
            'state': 'none', 'slots': [], 'checked_epoch': NOW - 100,
        }})
        points = self.series()['points']
        self.assertIsNone(points[0]['seats'])
        self.assertEqual(points[1], {'at': NOW - 100, 'seats': 0, 'sessions': 0, 'known_routes': 1})
        self.assertEqual(points[-1]['at'], NOW)

    def test_old_snapshot_can_seed_period_but_current_error_is_not_zero(self):
        storage.save_statuses(self.database, {KEY: {
            'state': 'error', 'slots': [], 'checked_epoch': NOW,
            'last_success_epoch': NOW - 8 * 86400,
            'last_availability': {'state': 'available', 'slots': [
                {'date': '01.01.2099', 'time': '14:00', 'seats': 5},
            ]},
        }})
        self.assertEqual([point['seats'] for point in self.series()['points']], [5, 5])

    def test_retention_limits_history_and_supported_long_periods(self):
        self.event(NOW - 70 * 86400, 8)
        self.event(NOW - 40 * 86400, 3)
        ninety = self.series(days=90)
        self.assertEqual([point['seats'] for point in ninety['points']], [None, 8, 3, 3])
        self.assertEqual(self.series(days=60)['points'][0]['seats'], 8)
        clipped = self.series(days=90, retention_days=30)
        self.assertTrue(all(point['seats'] is None for point in clipped['points']))
        for days in (0, 2, 91, True):
            with self.assertRaises(ValueError):
                self.series(days=days)

    def test_compression_bounds_response_and_preserves_short_peaks_of_both_metrics(self):
        with storage._connection(self.database) as connection, storage._transaction(connection):
            for number in range(4000):
                at = NOW - 4000 + number
                slots = [{'date': '01.01.2099', 'time': f'{hour:02d}:00', 'seats': 100 if number == 2001 else 1 + number % 2}
                         for hour in range(5 if number == 2011 else 1)]
                connection.execute(
                    """INSERT INTO availability_history
                    (event_id, detected_at, status_key, mode, record_type, new_state, new_slots_json, search_text)
                    VALUES (?, ?, ?, 'individual', 'initial', 'available', ?, '')""",
                    (str(number), datetime.fromtimestamp(at, timezone.utc).isoformat(timespec='microseconds'),
                     KEY, json.dumps(slots)),
                )
        result = self.series()
        self.assertTrue(result['compressed'])
        self.assertLessEqual(len(result['points']), 1600)
        self.assertEqual(max(point['seats'] or 0 for point in result['points']), 100)
        self.assertEqual(max(point['sessions'] or 0 for point in result['points']), 5)
        self.assertIsNone(result['points'][0]['seats'])
        self.assertEqual(result['points'][-1]['at'], NOW)

    def test_api_deduplicates_shared_routes_filters_excursions_and_rejects_bad_queries(self):
        catalog = {'cities': [{'code': 'test', 'name': 'Тест', 'excursions': [
            {'id': 'first', 'name': 'Первая', 'reservation_urls': {'individual': URL}},
            {'id': 'second', 'name': 'Вторая', 'reservation_urls': {'individual': URL}},
        ]}]}
        self.event(NOW - 86400, 7)
        with patch.object(bot, 'DATABASE_FILE', self.database), patch.object(bot, 'CATALOG', catalog):
            server = ThreadingHTTPServer(('127.0.0.1', 0), bot.StatusRequestHandler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f'http://127.0.0.1:{server.server_port}/api/availability-series?branch=test'
                with urlopen(base + '&days=90') as response:
                    result = json.loads(response.read())
                self.assertEqual(result['total_routes'], 1)
                self.assertEqual(result['points'][-1]['seats'], 7)
                with urlopen(base + '&excursion=catalog:test:first') as response:
                    self.assertEqual(json.loads(response.read())['total_routes'], 1)
                with urlopen(base + '&mode=group') as response:
                    self.assertEqual(json.loads(response.read())['total_routes'], 0)
                for suffix in ('&days=91', '&days=no', '&mode=no', '&excursion=catalog:else:first'):
                    with self.assertRaises(HTTPError) as error:
                        urlopen(base + suffix)
                    self.assertEqual(error.exception.code, 400)
                    error.exception.close()
                with self.assertRaises(HTTPError) as error:
                    urlopen(base.replace('branch=test', 'branch=missing'))
                self.assertEqual(error.exception.code, 400)
                error.exception.close()
            finally:
                server.shutdown()
                thread.join(timeout=2)
                server.server_close()


if __name__ == '__main__':
    unittest.main()
