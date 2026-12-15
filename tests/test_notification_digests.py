import html.parser
import json
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import bot
import storage


URL_A = 'https://museum.cbr.ru/excursions/digest-a/reservation-group/'
URL_B = 'https://museum.cbr.ru/excursions/digest-b/reservation-group/'
KEY_A = bot.site_status_key(URL_A, 'group')
KEY_B = bot.site_status_key(URL_B, 'group')
SLOT = {'date': '01.06.2099', 'time': '14:00', 'seats': 8}
OTHER_SLOT = {'date': '02.06.2099', 'time': '14:00', 'seats': 4}


def make_catalog(names=None):
    names = names or [('a', 'Экскурсия А', URL_A), ('b', 'Экскурсия Б', URL_B)]
    return {'updated_at': '2026-12-13T00:00:00+00:00', 'cities': [{
        'code': 'digest-test', 'name': 'Тестовый город', 'excursion_count': len(names),
        'excursions': [{
            'id': key,
            'name': name,
            'description_url': f'https://museum.cbr.ru/excursions/{key}/',
            'reservation_urls': {'group': url},
        } for key, name, url in names],
    }]}


class HTMLBalanceParser(html.parser.HTMLParser):
    VOID_TAGS = {'br', 'hr', 'img', 'meta', 'link', 'input'}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []

    def handle_starttag(self, tag, attrs):
        if tag not in self.VOID_TAGS:
            self.stack.append(tag)

    def handle_startendtag(self, tag, attrs):
        if tag not in self.VOID_TAGS:
            self.handle_starttag(tag, attrs)
            self.handle_endtag(tag)

    def handle_endtag(self, tag):
        if not self.stack or self.stack.pop() != tag:
            raise AssertionError(f'Некорректный HTML: закрывается {tag}, стек {self.stack}')


class AvailabilityDigestTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.root = Path(self.temporary_directory.name)
        self.db = self.root / 'bot.sqlite3'
        self.catalog = make_catalog()
        storage.initialize_database(self.db, self.root / 'state.json', [])
        for name, value in (
            ('DATABASE_FILE', self.db),
            ('CATALOG', self.catalog),
            ('TELEGRAM_ADMIN_CHANNEL_ID', '-100123'),
            ('TELEGRAM_CHANNEL_AVAILABILITY_MODE', 'all_changes'),
            ('TELEGRAM_STATUS_LAYOUT', 'vertical'),
        ):
            mock = patch.object(bot, name, value)
            mock.start()
            self.addCleanup(mock.stop)
        self.routes = {route['status_key']: route for route in bot.catalog_booking_routes(self.catalog)}
        self.event_number = 0

    def new_database(self, name):
        database = self.root / f'{name}.sqlite3'
        storage.initialize_database(database, self.root / f'{name}.json', [])
        return database

    def route(self, status_key=KEY_A):
        return self.routes[status_key]

    def set_user(
        self,
        chat_id,
        selections,
        mode='all_changes',
        layout='',
        database=None,
        notify_on_closed=True,
    ):
        database = database or self.db
        storage.ensure_user(database, chat_id)
        storage.set_subscriptions(
            database,
            chat_id,
            set(selections),
            status_layout=layout,
            notification_mode=mode,
            notify_on_closed_availability=notify_on_closed,
        )

    def save_route(self, route, slots, event_id=None, *, channel=True, database=None, clock=None):
        self.event_number += 1
        database = database or self.db
        status_key = route['status_key']
        state = 'available' if slots else 'none'
        checked_epoch = clock if clock is not None else time.time() + self.event_number / 1000
        payload = {
            'state': state,
            'slots': list(slots),
            'last_availability': {'state': state, 'slots': list(slots)},
            'checked_at': '13.12.2026 12:00:00',
            'checked_epoch': checked_epoch,
            'completed_epoch': checked_epoch,
            'last_attempt_epoch': checked_epoch,
            'last_success_epoch': checked_epoch,
        }
        channel_messages = (
            {bot.TELEGRAM_ADMIN_CHANNEL_ID: {'method': 'sendRichMessage', 'chat_id': bot.TELEGRAM_ADMIN_CHANNEL_ID}}
            if channel and bot.TELEGRAM_ADMIN_CHANNEL_ID else None
        )
        storage.save_status_and_enqueue(
            database,
            status_key,
            payload,
            event_id or f'digest-event-{self.event_number}',
            set(route['subscription_keys']),
            lambda *_: {},
            admin_channel_messages=channel_messages,
            history_associations=bot.availability_history_associations(route),
            digest_window=(60, 300),
        )
        return payload

    def enqueue_digest(self, route=None, *, database=None, chat_id='1', slots=None, event_id='event'):
        route = route or self.route()
        self.set_user(chat_id, route['subscription_keys'])
        self.save_route(route, slots or [SLOT], event_id, database=database)

    def digest(self, chat_id, database=None):
        database = database or self.db
        with storage._connection(database) as connection:
            row = connection.execute(
                """SELECT notification_outbox.id, notification_outbox.digest_id,
                    notification_outbox.chat_id, notification_outbox.kind
                    FROM notification_outbox WHERE notification_outbox.chat_id = ?
                        AND notification_outbox.kind = 'availability_digest'
                    ORDER BY notification_outbox.id LIMIT 1""",
                (str(chat_id),),
            ).fetchone()
        return dict(row) if row else None

    def build(self, chat_id, database=None):
        database = database or self.db
        notification = self.digest(chat_id, database)
        if notification is None:
            return []
        return bot._build_availability_digest_pages(notification, str(chat_id))

    def ready_all(self, database=None):
        database = database or self.db
        now = time.time()
        with storage._connection(database) as connection, storage._transaction(connection):
            connection.execute(
                "UPDATE notification_digests SET state = 'queued', due_at = ? WHERE state = 'collecting'",
                (now - 1,),
            )
            connection.execute(
                "UPDATE notification_outbox SET available_at = ? WHERE state = 'pending'",
                (now - 1,),
            )

    def history_count(self, database=None):
        with storage._connection(database or self.db) as connection:
            return connection.execute('SELECT COUNT(*) FROM availability_history').fetchone()[0]

    def test_one_digest_per_recipient_and_current_subscriptions(self):
        route_a = self.route(KEY_A)
        route_b = self.route(KEY_B)
        self.set_user('1', route_a['subscription_keys'] | route_b['subscription_keys'])
        self.set_user('2', route_b['subscription_keys'])
        self.save_route(route_a, [SLOT], 'route-a')
        self.save_route(route_b, [OTHER_SLOT], 'route-b')

        for chat_id in ('1', '2', '-100123'):
            with storage._connection(self.db) as connection:
                self.assertEqual(connection.execute(
                    """SELECT COUNT(*) FROM notification_outbox
                        WHERE chat_id = ? AND kind = 'availability_digest'""",
                    (chat_id,),
                ).fetchone()[0], 1)

        first_user = storage.get_notification_digest(self.db, self.digest('1')['digest_id'])
        second_user = storage.get_notification_digest(self.db, self.digest('2')['digest_id'])
        channel = storage.get_notification_digest(self.db, self.digest('-100123')['digest_id'])
        self.assertEqual({event['status_key'] for event in first_user['events']}, {KEY_A, KEY_B})
        self.assertEqual({event['status_key'] for event in second_user['events']}, {KEY_B})
        self.assertEqual({event['status_key'] for event in channel['events']}, {KEY_A, KEY_B})
        first_user_message = ''.join(self.build('1'))
        self.assertIn('Экскурсия А', first_user_message)
        self.assertEqual(first_user_message.count('<h3>#Тестовый_город</h3>'), 1)
        self.assertNotIn('Изменилось:</b>', first_user_message)
        self.assertNotIn('Экскурсия А', ''.join(self.build('2')))
        channel_message = ''.join(self.build('-100123'))
        self.assertEqual(first_user_message, channel_message)
        self.assertNotIn('Изменения доступности', channel_message)
        self.assertIn('Проверено ', channel_message)
        self.assertEqual(channel_message.count('<h3>#Тестовый_город</h3>'), 1)
        self.assertIn('👥 Групповая запись', channel_message)
        self.assertIn('🟢 Есть доступные сеансы', channel_message)
        self.assertIn('01.06.2099 · 14:00 · мест: 8', channel_message)
        self.assertNotIn('Изменилось:</b>', channel_message)
        self.assertNotIn('<p>#Тестовый_город</p>', channel_message)
        self.assertIn('Проверено ', first_user_message)
        self.assertNotIn('часть 1 из 1', channel_message)
        self.assertNotIn('За окно зафиксировано', channel_message)

        storage.set_subscriptions(self.db, '1', route_b['subscription_keys'])
        self.assertNotIn('Экскурсия А', ''.join(self.build('1')))

    def test_shared_route_preserves_all_selected_excursions_in_both_formats(self):
        bot.CATALOG = make_catalog([
            ('a', 'Экскурсия А', URL_A),
            ('b', 'Экскурсия Б', URL_A),
        ])
        route = bot.catalog_booking_routes(bot.CATALOG)[0]
        self.set_user('1', route['subscription_keys'], layout='table')
        self.set_user('2', {'catalog:digest-test:a|group'}, layout='vertical')
        self.save_route(route, [SLOT], 'shared-initial')
        self.save_route(route, [{**SLOT, 'seats': 5}], 'shared-change')

        channel = ''.join(self.build('-100123'))
        self.assertEqual(''.join(self.build('1')), channel)
        personal = ''.join(self.build('2'))
        self.assertIn('Экскурсия А', personal)
        self.assertNotIn('Экскурсия Б', personal)
        self.assertIn('Экскурсия Б', channel)
        self.assertEqual(channel.count('<h3>#Тестовый_город</h3>'), 1)
        self.assertEqual(channel.count('мест: 8 → 5'), 2)

    def test_card_state_uses_full_snapshot_and_links_only_available_sessions(self):
        route = self.route()
        self.save_route(route, [SLOT, OTHER_SLOT], 'baseline', channel=False)
        self.set_user('1', route['subscription_keys'])
        self.save_route(route, [{**OTHER_SLOT, 'seats': 7}], 'mixed-change')
        message = ''.join(self.build('1'))
        self.assertIn('🟢 Есть доступные сеансы', message)
        self.assertNotIn('🔴 Доступных сеансов нет', message)
        self.assertIn('<p>01.06.2099 · 14:00 · мест нет (было 8)</p>', message)
        self.assertIn(f'<a href="{URL_A}">02.06.2099 · 14:00 · мест: 4 → 7</a>', message)
        self.assertIn('<b>Сеансы</b>', message)

    def test_booking_modes_share_title_and_keep_separate_states_and_links(self):
        individual_url = URL_A.replace('reservation-group', 'reservation-individual')
        bot.CATALOG = make_catalog()
        bot.CATALOG['cities'][0]['excursions'][0]['reservation_urls']['individual'] = individual_url
        routes = {route['mode']: route for route in bot.catalog_booking_routes(bot.CATALOG)}
        group = routes['group']
        individual = routes['individual']
        self.set_user('1', group['subscription_keys'])
        self.save_route(group, [SLOT], 'group-initial')
        self.save_route(individual, [OTHER_SLOT], 'individual-initial')
        self.save_route(group, [], 'group-closed')

        channel = ''.join(self.build('-100123'))
        personal = ''.join(self.build('1'))
        self.assertEqual(channel.count('Экскурсия А'), 1)
        self.assertIn('👥 Групповая запись<br/>🔴 Доступных сеансов нет', channel)
        self.assertIn('🚶 Индивидуальная запись<br/>🟢 Есть доступные сеансы', channel)
        self.assertIn(f'<a href="{individual_url}">02.06.2099 · 14:00 · мест: 4</a>', channel)
        self.assertNotIn('🚶 Индивидуальная запись', personal)
        self.assertNotIn(individual_url, personal)

    def test_100_events_survive_restart_and_use_one_queue_row(self):
        route = self.route()
        self.set_user('1', route['subscription_keys'])
        for number in range(1, 101):
            self.save_route(route, [{**SLOT, 'seats': number}], f'event-{number}', channel=False)
        with storage._connection(self.db) as connection:
            self.assertEqual(connection.execute(
                "SELECT COUNT(*) FROM notification_outbox WHERE chat_id = '1'"
            ).fetchone()[0], 1)
            self.assertEqual(connection.execute(
                "SELECT COUNT(*) FROM notification_digest_events WHERE recipient_id = '1'"
            ).fetchone()[0], 100)
        self.assertEqual(self.history_count(), 100)

        digest_id = self.digest('1')['digest_id']
        storage.initialize_database(self.db, self.root / 'state.json', [])
        persisted = storage.get_notification_digest(self.db, digest_id)
        self.assertEqual(len(persisted['events']), 100)
        self.assertEqual(self.history_count(), 100)
        summary = ''.join(self.build('1'))
        self.assertNotIn('За окно зафиксировано', summary)
        self.assertNotIn('страница 1 из 1', summary)
        self.assertIn('01.06.2099 · 14:00', summary)
        self.assertIn('мест: 1 → 100', summary)
        self.assertNotIn('0 →', summary)

        self.ready_all()
        claimed = storage.claim_notification(self.db, time.time())
        self.assertEqual(claimed['digest_id'], digest_id)
        storage.finish_notification(self.db, claimed['id'])
        self.assertIsNone(storage.claim_notification(self.db, time.time() + 1))
        self.assertEqual(self.history_count(), 100)

    def test_return_to_baseline_cancels_private_and_channel_digests_but_keeps_history(self):
        route = self.route()
        checked_epoch = time.time()
        self.save_route(route, [SLOT], 'baseline', channel=False, clock=checked_epoch)
        self.set_user('1', route['subscription_keys'])
        self.save_route(route, [{**SLOT, 'seats': 6}], 'decrease', clock=checked_epoch)
        self.save_route(route, [SLOT], 'rebound', clock=checked_epoch)

        recipients = ('1', '-100123')
        for chat_id in recipients:
            digest = self.digest(chat_id)
            events = storage.get_notification_digest(self.db, digest['digest_id'])['events']
            self.assertEqual([event['event_id'] for event in events], ['decrease', 'rebound'])
            self.assertEqual(self.build(chat_id), [])

        self.ready_all()
        with patch.object(bot, 'send_rich_message') as send:
            for _ in recipients:
                self.assertTrue(bot.deliver_one_notification())
        send.assert_not_called()
        for chat_id in recipients:
            self.assertEqual(storage.get_notification_state(self.db, self.digest(chat_id)['id']), 'cancelled')
        self.assertEqual(self.history_count(), 3)

    def test_return_to_baseline_does_not_hide_changes_to_other_sessions(self):
        route = self.route()
        self.save_route(route, [SLOT, OTHER_SLOT], 'baseline', channel=False)
        self.set_user('1', route['subscription_keys'])
        self.save_route(route, [{**SLOT, 'seats': 6}, OTHER_SLOT], 'decrease')
        self.save_route(route, [SLOT, {**OTHER_SLOT, 'seats': 7}], 'rebound-and-increase')

        for chat_id in ('1', '-100123'):
            page = ''.join(self.build(chat_id))
            self.assertNotIn(SLOT['date'], page)
            self.assertIn(OTHER_SLOT['date'], page)
            self.assertIn('02.06.2099 · 14:00', page)
            self.assertIn('мест: 4 → 7', page)

    def test_increases_only_ignores_temporary_growth_that_is_gone_by_send(self):
        route = self.route()
        checked_epoch = time.time()
        self.save_route(route, [{**SLOT, 'seats': 8}], 'baseline', channel=False, clock=checked_epoch)
        self.set_user('1', route['subscription_keys'], 'increases_only')
        self.save_route(route, [{**SLOT, 'seats': 10}], 'temporary-growth', channel=False,
                        clock=checked_epoch)
        self.save_route(route, [{**SLOT, 'seats': 8}], 'returned-to-baseline', channel=False,
                        clock=checked_epoch)
        self.assertEqual(self.build('1'), [])
        self.assertEqual(self.history_count(), 3)

    def test_sessions_compare_by_date_and_time_and_describe_closures(self):
        previous = {'state': 'available', 'slots': [
            {'date': '01.06.2099', 'time': '14:00', 'seats': 8},
            {'date': '02.06.2099', 'time': '14:00', 'seats': 4},
            {'date': '01.06.2099', 'time': '15:00', 'seats': 6},
        ]}
        current = {'state': 'available', 'slots': [
            {'date': '01.06.2099', 'time': '14:00', 'seats': 5},
            {'date': '03.06.2099', 'time': '14:00', 'seats': 2},
            {'date': '01.06.2099', 'time': '15:00', 'seats': 9},
        ]}
        changes = bot.availability_seat_changes(previous, current)
        by_session = {(item['date'], item['time']): item for item in changes}
        self.assertEqual(by_session[('01.06.2099', '14:00')]['kind'], 'decreased')
        self.assertEqual(by_session[('01.06.2099', '14:00')]['previous_seats'], 8)
        self.assertEqual(by_session[('01.06.2099', '14:00')]['current_seats'], 5)
        self.assertEqual(by_session[('01.06.2099', '15:00')]['kind'], 'increased')
        self.assertEqual(by_session[('02.06.2099', '14:00')]['kind'], 'closed')
        self.assertIsNone(by_session[('02.06.2099', '14:00')]['current_seats'])
        self.assertEqual(by_session[('03.06.2099', '14:00')]['kind'], 'new')
        self.assertEqual(bot._digest_session_label(by_session[('02.06.2099', '14:00')]),
                         '02.06.2099 · 14:00 · мест нет (было 4)')
        first = bot.availability_seat_changes(None, {'state': 'available', 'slots': [SLOT]})
        self.assertEqual(first[0]['kind'], 'first_seen')
        self.assertEqual(bot._digest_session_label(first[0]), '01.06.2099 · 14:00 · мест: 8')

    def test_all_changes_is_default_and_only_when_places_filter_uses_final_state(self):
        route = self.route()

        def case(
            name,
            baseline,
            final,
            notification_mode='increases_only',
            channel_mode='all_changes',
            notify_on_closed=True,
        ):
            database = self.new_database(name)
            with patch.object(bot, 'DATABASE_FILE', database), \
                    patch.object(bot, 'TELEGRAM_CHANNEL_AVAILABILITY_MODE', channel_mode):
                if baseline is not None:
                    with patch.object(bot, 'TELEGRAM_ADMIN_CHANNEL_ID', ''):
                        self.save_route(route, baseline, f'{name}-baseline', channel=False, database=database)
                self.set_user(
                    '1',
                    route['subscription_keys'],
                    notification_mode,
                    database=database,
                    notify_on_closed=notify_on_closed,
                )
                self.save_route(route, final, f'{name}-change', database=database)
                user_pages = self.build('1', database)
                channel_pages = self.build('-100123', database)
                return user_pages, channel_pages, storage.get_availability_history(database)

        default = storage.get_user_settings_snapshot(self.db, 1)[3]
        self.assertEqual(default, 'all_changes')
        self.assertTrue(storage.get_user_settings_snapshot(self.db, 1)[4])

        decrease, channel_decrease, decrease_history = case(
            'decrease', [SLOT], [{**SLOT, 'seats': 5}], 'increases_only', 'all_changes'
        )
        self.assertEqual(decrease, [])
        self.assertIn('01.06.2099 · 14:00', ''.join(channel_decrease))
        self.assertIn('мест: 8 → 5', ''.join(channel_decrease))
        self.assertEqual(len(decrease_history['events']), 2)

        filtered_channel, channel_filtered, _ = case(
            'channel-filtered-decrease', [SLOT], [{**SLOT, 'seats': 5}],
            'increases_only', 'increases_only'
        )
        self.assertEqual(filtered_channel, [])
        self.assertEqual(channel_filtered, [])

        increase, _, _ = case('increase', [SLOT], [{**SLOT, 'seats': 10}])
        self.assertIn('01.06.2099 · 14:00', ''.join(increase))
        self.assertIn('мест: 8 → 10', ''.join(increase))

        new_session, _, _ = case(
            'new-session', [SLOT], [SLOT, {'date': '04.06.2099', 'time': '10:00', 'seats': 3}]
        )
        self.assertIn('04.06.2099 · 10:00', ''.join(new_session))
        self.assertIn('04.06.2099 · 10:00 · +3 места', ''.join(new_session))

        closed, _, _ = case('closed', [SLOT], [], 'increases_only')
        self.assertIn('01.06.2099 · 14:00', ''.join(closed))
        self.assertIn('01.06.2099 · 14:00 · мест нет (было 8)', ''.join(closed))

        closed_disabled, closed_disabled_channel, _ = case(
            'closed-disabled', [SLOT], [], 'increases_only', notify_on_closed=False
        )
        self.assertEqual(closed_disabled, [])
        self.assertIn(
            '01.06.2099 · 14:00',
            ''.join(closed_disabled_channel),
        )
        self.assertIn(
            '01.06.2099 · 14:00 · мест нет (было 8)',
            ''.join(closed_disabled_channel),
        )

        all_changes_closed_disabled, _, _ = case(
            'all-changes-closed-disabled', [SLOT], [], 'all_changes', notify_on_closed=False
        )
        self.assertEqual(all_changes_closed_disabled, [])

        first, _, _ = case('first-seen', None, [SLOT], 'increases_only')
        first_text = ''.join(first)
        self.assertIn('01.06.2099 · 14:00', first_text)
        self.assertIn('01.06.2099 · 14:00 · мест: 8', first_text)
        self.assertNotIn('0 →', first_text)

        all_changes, _, _ = case('all-changes', [SLOT], [{**SLOT, 'seats': 5}], 'all_changes')
        self.assertIn('01.06.2099 · 14:00', ''.join(all_changes))
        self.assertIn('мест: 8 → 5', ''.join(all_changes))

    def test_preference_and_layout_changes_during_wait_are_used_without_hiding_history(self):
        route = self.route()
        self.save_route(route, [SLOT], 'baseline', channel=False)
        self.set_user('1', route['subscription_keys'], 'all_changes', 'table')
        self.save_route(route, [{**SLOT, 'seats': 5}], 'decrease')
        table_setting_message = ''.join(self.build('1'))
        self.assertNotIn('<table', table_setting_message)
        selections, revision, _, _, _ = storage.get_user_settings_snapshot(self.db, '1')
        storage.save_user_settings_snapshot(
            self.db,
            '1',
            selections,
            revision,
            'vertical',
            'increases_only',
            set(route['subscription_keys']),
        )
        self.assertEqual(self.build('1'), [])
        self.assertIn('мест: 8 → 5', table_setting_message)
        self.assertEqual(self.history_count(), 2)

        loaded = bot.process_miniapp_request
        with patch.object(bot, 'authenticate_miniapp_init_data', return_value='1'):
            result = loaded({'action': 'load'})
        self.assertEqual(result['availability_notification_mode'], 'increases_only')
        self.assertEqual(result['status_layout'], 'vertical')
        self.assertTrue(result['notify_on_closed_availability'])
        with patch.object(bot, 'authenticate_miniapp_init_data', return_value='1'):
            saved = loaded({
                'action': 'save',
                'subscriptions': result['subscriptions'],
                'settings_version': result['settings_version'],
                'status_layout': result['status_layout'],
                'availability_notification_mode': result['availability_notification_mode'],
                'notify_on_closed_availability': False,
            })
        self.assertFalse(saved['notify_on_closed_availability'])
        self.assertFalse(storage.get_user_settings_snapshot(self.db, '1')[4])

    def test_settings_revision_covers_preferences_and_migration_defaults_existing_users(self):
        route = self.route()
        storage.ensure_user(self.db, '1')
        original = storage.get_user_settings_snapshot(self.db, '1')
        self.assertEqual(original[3], 'all_changes')
        self.assertTrue(original[4])
        saved = storage.save_user_settings_snapshot(
            self.db, '1', set(route['subscription_keys']), original[1], 'table', 'increases_only',
            set(route['subscription_keys']),
        )
        self.assertNotEqual(saved[1], original[1])
        closed_disabled = storage.save_user_settings_snapshot(
            self.db,
            '1',
            set(route['subscription_keys']),
            saved[1],
            'table',
            'increases_only',
            set(route['subscription_keys']),
            False,
        )
        self.assertNotEqual(closed_disabled[1], saved[1])
        self.assertFalse(closed_disabled[4])
        with self.assertRaises(storage.SettingsConflictError):
            storage.save_user_settings_snapshot(
                self.db, '1', set(route['subscription_keys']), saved[1], 'table', 'all_changes',
                set(route['subscription_keys']),
            )

        legacy = self.new_database('schema-eight')
        storage.ensure_user(legacy, 'legacy-user')
        with storage._connection(legacy) as connection, storage._transaction(connection):
            connection.execute('DROP INDEX notification_outbox_digest')
            connection.execute('ALTER TABLE notification_outbox DROP COLUMN digest_id')
            connection.execute('DROP TABLE notification_digest_events')
            connection.execute('DROP TABLE notification_digests')
            connection.execute('ALTER TABLE users DROP COLUMN availability_notification_mode')
            connection.execute("UPDATE metadata SET value = '8' WHERE key = 'schema_version'")
        storage.initialize_database(legacy, self.root / 'schema-eight.json', [])
        self.assertEqual(storage.get_user_settings_snapshot(legacy, 'legacy-user')[3], 'all_changes')
        self.assertTrue(storage.get_user_settings_snapshot(legacy, 'legacy-user')[4])

    def test_expiry_stale_version_unsubscribe_and_retry_are_safe(self):
        route = self.route()
        self.set_user('1', route['subscription_keys'])
        self.save_route(route, [SLOT], 'first', channel=False)
        digest = self.digest('1')
        digest_data = storage.get_notification_digest(self.db, digest['digest_id'])
        self.assertEqual(len(digest_data['events']), 1)

        statuses = storage.get_statuses(self.db, {KEY_A})
        statuses[KEY_A]['availability_version'] = 'newer-version'
        storage.save_statuses(self.db, statuses)
        self.assertEqual(self.build('1'), [])
        self.save_route(route, [{**SLOT, 'seats': 7}], 'newer', channel=False)
        pages = self.build('1')
        self.assertTrue(pages)

        storage.set_subscriptions(self.db, '1', set())
        self.assertEqual(storage.get_notification_state(self.db, digest['id']), 'cancelled')
        self.assertFalse(bot.deliver_one_notification())

        self.set_user('1', route['subscription_keys'])
        self.save_route(route, [{**SLOT, 'seats': 6}], 'retry', channel=False)
        self.ready_all()
        with patch.object(bot, 'send_rich_message', return_value={'result': {'message_id': 44}}) as send:
            self.assertTrue(bot.deliver_one_notification())
            self.assertFalse(bot.deliver_one_notification())
        send.assert_called_once()

    def test_expired_digest_event_is_cancelled_without_delivery(self):
        route = self.route()
        self.set_user('1', route['subscription_keys'])
        self.save_route(route, [SLOT], 'expired-event', channel=False)
        digest = self.digest('1')
        with storage._connection(self.db) as connection:
            connection.execute(
                'UPDATE notification_digest_events SET expires_at = ? WHERE digest_id = ?',
                (time.time() - 1, digest['digest_id']),
            )
        self.ready_all()
        with patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        send.assert_not_called()
        self.assertEqual(storage.get_notification_state(self.db, digest['id']), 'cancelled')

    def test_long_private_digest_pages_are_valid_and_recipient_bound(self):
        names = [
            (f'long-{index:03d}', f'Экскурсия {index:03d} ' + 'Название ' * 35,
             f'https://museum.cbr.ru/excursions/long-{index:03d}/reservation-group/')
            for index in range(100)
        ]
        self.catalog = make_catalog(names)
        bot.CATALOG = self.catalog
        routes = bot.catalog_booking_routes(self.catalog)
        self.set_user('1', set().union(*(route['subscription_keys'] for route in routes)), layout='vertical')
        for index, route in enumerate(routes):
            self.save_route(route, [SLOT], f'long-digest-{index}', channel=False)
        digest = self.digest('1')
        pages = self.build('1')
        self.assertGreater(len(pages), 1)
        for page in pages:
            self.assertLessEqual(len(page.encode('utf-8')), bot.TELEGRAM_RICH_MESSAGE_MAX_BYTES)
            self.assertLess(bot._rich_message_block_count(page), bot.TELEGRAM_RICH_MESSAGE_MAX_BLOCKS)
            parser = HTMLBalanceParser()
            parser.feed(page)
            parser.close()
            self.assertEqual(parser.stack, [])
        self.assertEqual(
            sum(page.count('01.06.2099 · 14:00 · мест: 8') for page in pages),
            100,
        )

        self.ready_all()
        with patch.object(bot, 'send_rich_message', return_value={'result': {'message_id': 777}}) as send:
            self.assertTrue(bot.deliver_one_notification())
        send.assert_called_once()
        self.assertIsNone(storage.get_notification_digest_page(self.db, digest['digest_id'], '2', 777))
        callback = {
            'id': 'private-page',
            'from': {'id': 1},
            'data': f"digest:{digest['digest_id']}:1",
            'message': {'message_id': 777, 'chat': {'id': 1, 'type': 'private'}},
        }
        with patch.object(bot, 'telegram') as telegram:
            bot.handle_callback({}, callback)
        edits = [call for call in telegram.call_args_list if call.args[0] == 'editMessageText']
        self.assertEqual(len(edits), 1)
        self.assertIn(pages[1], edits[0].args[1]['rich_message']['html'])

        foreign = {**callback, 'id': 'foreign-page', 'from': {'id': 2}}
        with patch.object(bot, 'telegram') as telegram:
            bot.handle_callback({}, foreign)
        self.assertFalse(any(call.args[0] == 'editMessageText' for call in telegram.call_args_list))

    def test_channel_long_digest_uses_ordered_numbered_parts(self):
        names = [
            (f'channel-{index:03d}', f'Экскурсия канала {index:03d} ' + 'Название ' * 35,
             f'https://museum.cbr.ru/excursions/channel-{index:03d}/reservation-group/')
            for index in range(100)
        ]
        self.catalog = make_catalog(names)
        bot.CATALOG = self.catalog
        routes = bot.catalog_booking_routes(self.catalog)
        for index, route in enumerate(routes):
            self.save_route(route, [SLOT], f'channel-long-{index}')
        pages = self.build('-100123')
        self.assertGreater(len(pages), 1)
        self.assertIn('Часть 1 из', pages[0])
        self.assertIn(f'Часть {len(pages)} из {len(pages)}', pages[-1])
        self.assertEqual(sum(page.count('01.06.2099 · 14:00 · мест: 8') for page in pages), len(names))
        self.ready_all()
        with patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        self.assertEqual(send.call_count, len(pages))
        self.assertIn('Часть 1 из', send.call_args_list[0].args[1])
        self.assertIn(f'Часть {len(pages)} из {len(pages)}', send.call_args_list[-1].args[1])

    def test_window_quiet_time_maximum_and_invalid_env_fallback(self):
        route = self.route()
        self.set_user('1', route['subscription_keys'])
        base = 1_800_000_000.0
        for offset in range(0, 300, 50):
            with patch.object(storage.time, 'time', return_value=base + offset):
                self.save_route(route, [{**SLOT, 'seats': 8 + offset // 50}], f'clock-{offset}',
                                channel=False, clock=base + offset)
        with storage._connection(self.db) as connection:
            digests = [dict(row) for row in connection.execute(
                "SELECT first_event_epoch, due_at, state FROM notification_digests ORDER BY first_event_epoch"
            )]
        self.assertEqual(len(digests), 1)
        self.assertEqual(digests[0]['due_at'], base + 300)
        with patch.object(storage.time, 'time', return_value=base + 300):
            self.save_route(route, [{**SLOT, 'seats': 15}], 'clock-300', channel=False, clock=base + 300)
        with storage._connection(self.db) as connection:
            self.assertEqual(connection.execute(
                "SELECT COUNT(*) FROM notification_digests"
            ).fetchone()[0], 2)

        environment = dict(__import__('os').environ)
        environment.update({
            'NOTIFICATION_DIGEST_SILENCE_SECONDS': 'bad',
            'NOTIFICATION_DIGEST_MAX_SECONDS': '-1',
            'TELEGRAM_CHANNEL_AVAILABILITY_MODE': 'unknown',
        })
        result = subprocess.run(
            [sys.executable, '-c',
             'import bot; print(bot.NOTIFICATION_DIGEST_SILENCE_SECONDS, '
             'bot.NOTIFICATION_DIGEST_MAX_SECONDS, bot.TELEGRAM_CHANNEL_AVAILABILITY_MODE)'],
            cwd=Path(__file__).parents[1],
            env=environment,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(result.stdout.rstrip().endswith('60 300 all_changes'))


if __name__ == '__main__':
    unittest.main()
