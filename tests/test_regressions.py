"""Offline regressions: isolated SQLite, fake museum responses and Telegram."""

import copy
import html
import http.client
import io
import json
import os
import queue
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timezone
from contextlib import chdir, closing
from pathlib import Path
from unittest.mock import patch

import bot
import catalog
import storage


URL = 'https://museum.cbr.ru/excursions/test/reservation-group/'
KEY = bot.site_status_key(URL, 'group')
A, B = 'catalog:test:a|group', 'catalog:test:b|group'
SLOT = {'date': '01.01.2099', 'time': '14:00', 'seats': 3}
CATALOG = {'updated_at': '2026-12-09T00:00:00+00:00', 'cities': [
    {'code': 'test', 'name': 'Тестовый город', 'excursion_count': 2, 'excursions': [
        {'id': 'a', 'name': 'Первая', 'reservation_urls': {'group': URL}},
        {'id': 'b', 'name': 'Вторая', 'reservation_urls': {'group': URL}},
    ]},
]}


class DatabaseCase(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.db = self.root / 'bot.sqlite3'
        storage.initialize_database(self.db, self.root / 'state.json', [])
        original_urlopen = bot.urllib.request.urlopen
        def isolated_urlopen(request, timeout=socket._GLOBAL_DEFAULT_TIMEOUT, *args, **kwargs):
            address = getattr(request, 'full_url', request)
            host = urllib.parse.urlsplit(str(address)).hostname
            if host in ('127.0.0.1', 'localhost', '::1', '0.0.0.0'):
                if timeout is socket._GLOBAL_DEFAULT_TIMEOUT:
                    return original_urlopen(request, *args, **kwargs)
                return original_urlopen(request, timeout=timeout, *args, **kwargs)
            if host == 'api.telegram.org':
                raise AssertionError('Telegram API вызван без тестовой подмены; сеть запрещена.')
            raise AssertionError(f'Внешний HTTP-запрос заблокирован в изолированном тесте: {host}')
        isolated_http = patch.object(bot.urllib.request, 'urlopen', side_effect=isolated_urlopen)
        isolated_http.start()
        self.addCleanup(isolated_http.stop)
        isolated_telegram_files = patch.object(
            bot.http.client,
            'HTTPSConnection',
            side_effect=AssertionError('Telegram sendDocument запрещён в изолированном тесте.'),
        )
        isolated_telegram_files.start()
        self.addCleanup(isolated_telegram_files.stop)
        for name, value in [('DATABASE_FILE', self.db), ('CATALOG', copy.deepcopy(CATALOG)),
                            ('TELEGRAM_DELIVERY', {'state': 'running', 'pause_until': 0.0, 'last_error': ''}),
                            ('NOTIFICATION_DIGEST_SILENCE_SECONDS', 0),
                            ('ADMIN_IDS', set()), ('SITE_ROUTE_QUEUE', bot.RouteQueue()),
                            ('STORAGE_HEALTH', {'ok': True, 'last_error': '', 'errors': {}})]:
            mock = patch.object(bot, name, value)
            mock.start()
            self.addCleanup(mock.stop)
        request_event = patch.object(bot, 'SITE_CHECK_REQUESTED', threading.Event())
        request_event.start()
        self.addCleanup(request_event.stop)
        for collection in (bot.SITE_LAST_CHECKED, bot.SITE_LAST_ATTEMPT_EPOCH, bot.SITE_SCHEDULED,
                           bot.SITE_RETRY_AFTER, bot.SITE_FAILURE_COUNTS, bot.SITE_ENQUEUED,
                           bot.SITE_ACTIVE_SINCE, bot.SITE_IN_PROGRESS, bot.SITE_FAST_URLS):
            collection.clear()
        bot.SITE_PRIORITY_REQUESTS.clear()
        self.state = {'statuses': {}}
        self.route = bot.catalog_booking_routes()[0]
        storage.set_subscriptions(self.db, 1, {A, B})

    def rows(self):
        with storage._connection(self.db) as connection:
            return [dict(row) for row in connection.execute('SELECT * FROM notification_outbox ORDER BY id')]

    def scan(self, result):
        bot.SITE_LAST_CHECKED.clear()
        with patch.object(bot, 'fetch_page', return_value=(('', 'group'), result)):
            return bot._check_site_route(self.route, 0, self.state, 900)

    def enqueue(self, state='available', event='e', slots=None, error_event=None, admins=None):
        payload = {'state': state, 'slots': [SLOT] if slots is None else slots,
                   'checked_at': str(time.time())}
        if state in ('error', 'unknown'):
            payload['slots'] = []
            payload['last_availability'] = {'state': 'available', 'slots': [SLOT]}
        def message(chat, selections):
            return {'method': 'sendMessage', 'chat_id': chat, 'message': 'Тест'}
        storage.save_status_and_enqueue(self.db, KEY, payload, event, {A, B}, message,
                                        error_event, message, admins)
        return payload


class AdminSubscriptionStatisticsTests(DatabaseCase):
    def test_admin_distinguishes_paused_selections_from_active_subscriptions(self):
        storage.set_subscriptions(self.db, 1, set())
        storage.set_subscriptions(self.db, 2, {B})
        current_catalog = {
            'updated_at': '2026-12-13T00:00:00+00:00',
            'cities': [{'code': 'test', 'name': 'Тестовый город', 'excursion_count': 1, 'excursions': [
                {'id': 'a', 'name': 'Первая', 'reservation_urls': {'group': URL}},
            ]}],
        }
        with patch.object(bot, 'CATALOG', current_catalog):
            admin_text, _ = bot.admin_panel('subscriptions')
            user_text = bot.subscription_panel_text({B}, False)

        self.assertIn('Пользователей с действующими подписками: <b>0</b>', admin_text)
        self.assertIn('Действующих подписок: <b>0</b>', admin_text)
        self.assertIn('Приостановленных выборов: <b>1</b> · пользователей: <b>1</b>', admin_text)
        self.assertIn('Городов с действующими подписками: <b>0</b>', admin_text)
        self.assertIn('Действующих подписок пока нет.', admin_text)
        self.assertNotIn('Подписок пока нет.', admin_text)
        self.assertIn('Действующие подписки: нет', user_text)
        self.assertIn('Приостановленные подписки:', user_text)

    def test_overview_counts_unique_fresh_pages_and_unfinished_notification_jobs(self):
        now = time.time()
        current_catalog = copy.deepcopy(CATALOG)
        entries = current_catalog['cities'][0]['excursions']
        statuses = {KEY: {'state': 'none', 'slots': [], 'checked_epoch': now}}
        for name, result in (
            ('stale', {'state': 'none', 'slots': [], 'checked_epoch': now - 3601}),
            ('error', {'state': 'error', 'checked_epoch': now}),
            ('missing', None),
        ):
            url = URL.replace('/test/', f'/{name}/')
            entries.append({'id': name, 'name': name, 'reservation_urls': {'group': url}})
            if result:
                statuses[bot.site_status_key(url, 'group')] = result
        storage.save_statuses(self.db, statuses)
        with storage._connection(self.db) as connection:
            for name, state, age in (('waiting', 'pending', 125), ('sending', 'processing', 30),
                                     ('delivered', 'sent', 86400), ('cancelled', 'cancelled', 86400)):
                created_at = datetime.fromtimestamp(now - age, timezone.utc).isoformat()
                connection.execute(
                    """INSERT INTO notification_outbox(event_id, chat_id, payload_json, state, created_at)
                    VALUES (?, '1', '{}', ?, ?)""", (name, state, created_at),
                )
        with patch.object(bot, 'CATALOG', current_catalog), patch.object(bot.time, 'time', return_value=now), \
                patch.object(bot, 'SITE_NIGHT_REFRESH_SECONDS', 0), patch.object(bot, 'SITE_REFRESH_SECONDS', 900), \
                patch.dict(bot.SCHEDULER, state='running', heartbeat_epoch=now, last_scan_epoch=now):
            text, keyboard = bot.admin_panel()

        self.assertIn('Свежих страниц: <b>1 из 4</b> (25%)', text)
        self.assertIn('Требуют внимания: <b>3</b>', text)
        self.assertIn('В очереди и отправке: <b>2</b>', text)
        self.assertIn('Возраст старейшего задания: <b>2 мин 5 с</b>', text)
        self.assertIn('Последняя завершённая проверка:', text)
        self.assertNotIn('Последний обход:', text)
        self.assertNotIn('p95', text)
        self.assertNotIn('Тестовый город', text)
        callbacks = {button['callback_data'] for row in keyboard['inline_keyboard'] for button in row}
        self.assertIn('admin:view:subscriptions:0', callbacks)
        self.assertIn('admin:view:diagnostics:0', callbacks)

    def test_empty_catalog_and_queue_do_not_claim_freshness_or_waiting_jobs(self):
        with patch.object(bot, 'CATALOG', {'cities': []}):
            text, _ = bot.admin_panel()
        self.assertIn('Страниц для проверки нет.', text)
        self.assertIn('Очередь отправки пуста.', text)
        self.assertNotIn('100%', text)
        self.assertNotIn('Возраст старейшего задания:', text)

    def test_subscription_pages_escape_city_names_and_keep_page_on_refresh(self):
        cities = [{
            'code': f'city{index}', 'name': f'Город {index:02} <&>', 'excursions': [
                {'id': 'a', 'name': 'Экскурсия', 'reservation_urls': {'group': URL}},
            ],
        } for index in range(13)]
        selections = {f"catalog:{city['code']}:a|group" for city in cities}
        storage.set_subscriptions(self.db, 1, selections)
        with patch.object(bot, 'CATALOG', {'cities': cities}), patch.object(bot, 'ADMIN_IDS', {'1'}), \
                patch.object(bot, 'telegram', return_value={}) as telegram:
            first, _ = bot.admin_panel('subscriptions')
            last, last_keyboard = bot.admin_panel('subscriptions', 999)
            self.assertIn('Страница 1 из 3', first)
            self.assertIn('Город 00 &lt;&amp;&gt;', first)
            self.assertIn('Город 05 &lt;&amp;&gt;', first)
            self.assertNotIn('Город 06', first)
            self.assertIn('Подписок на группы: <b>1</b>', first)
            self.assertIn('Страница 3 из 3', last)
            self.assertIn('Город 12 &lt;&amp;&gt;', last)
            self.assertNotIn('Город 11', last)
            refresh = next(button for row in last_keyboard['inline_keyboard'] for button in row
                           if button['text'] == '🔄 Обновить')
            bot.handle_callback({}, self.admin_callback(refresh['callback_data']))
        edit = next(call.args[1] for call in telegram.call_args_list if call.args[0] == 'editMessageText')
        self.assertIn('Страница 3 из 3', edit['text'])
        self.assertEqual(edit['reply_markup'], last_keyboard)
        self.assertLess(len(first), 4096)

    def test_diagnostics_explains_measurement_window_and_formats_durations(self):
        now = time.time()
        metrics = bot.RoutePerformanceMetrics()
        metrics.observe('ordinary', 'queue_wait', 0.323)
        metrics.observe('ordinary', 'museum_response', 0.467)
        for _ in range(15):
            metrics.observe('ordinary', 'delivery', 61.015)
        metrics.observe('ordinary', 'delivery', 92.502)
        metrics.increment('ordinary', 'museum_attempts')
        metrics.increment('ordinary', 'telegram_retries')
        with patch.object(bot, 'ROUTE_PERFORMANCE', metrics), patch.object(bot.time, 'time', return_value=now), \
                patch.object(bot, 'SERVICE_STARTED', now - 86460), \
                patch.dict(bot.SCHEDULER, state='running', heartbeat_epoch=now - 20,
                           last_scan_epoch=now, successful_checks=6256, failed_checks=0,
                           last_error='<ошибка>'):
            text, keyboard = bot.admin_panel('diagnostics')
        self.assertIn('сигнал активности устарел', text)
        self.assertIn('Проверок успешно: <b>6 256</b>', text)
        self.assertIn('по последним замерам: до 2 048 на показатель и режим', text)
        self.assertIn('Счётчики — с запуска:', text)
        self.assertIn('Ответ музея: медиана <b>467 мс</b>', text)
        self.assertIn('От создания задания до отправки: медиана <b>1 мин 1 с</b> · p95 1 мин 33 с', text)
        self.assertIn('Повторных обработок уведомлений: 1', text)
        self.assertIn('Последняя ошибка планировщика: &lt;ошибка&gt;', text)
        self.assertEqual(text.count('Измерений пока нет.'), 1)
        self.assertNotIn('61015', text)
        self.assertIn('admin:view:diagnostics:0', str(keyboard))
        self.assertLess(len(text), 4096)

    def admin_callback(self, data, requester='1', chat='1'):
        return {'id': 'admin-test', 'from': {'id': requester}, 'data': data,
                'message': {'message_id': 7, 'chat': {'id': chat, 'type': 'private'}}}

    def test_admin_navigation_denies_non_admins_and_foreign_private_chats(self):
        for data in ('admin:view:overview:0', 'admin:view:subscriptions:1', 'admin:view:diagnostics:0',
                     'admin:refresh', 'admin:backup'):
            for requester, chat in (('2', '2'), ('1', '2'), ('2', '1')):
                with self.subTest(data=data, requester=requester, chat=chat), \
                        patch.object(bot, 'ADMIN_IDS', {'1'}), patch.object(bot, 'telegram') as telegram, \
                        patch.object(bot, 'admin_panel') as render, \
                        patch.object(bot, 'start_admin_database_backup') as backup:
                    bot.handle_callback({}, self.admin_callback(data, requester, chat))
                    render.assert_not_called()
                    backup.assert_not_called()
                    telegram.assert_called_once_with('answerCallbackQuery', {
                        'callback_query_id': 'admin-test', 'text': 'Нет доступа.',
                    })

    def test_admin_navigation_rejects_malformed_sections_and_pages(self):
        for data in ('admin:view:unknown:0', 'admin:view:subscriptions:-1', 'admin:view:subscriptions:1000000',
                     'admin:view:subscriptions:abc', 'admin:view:subscriptions', 'admin:unknown'):
            with self.subTest(data=data), patch.object(bot, 'ADMIN_IDS', {'1'}), \
                    patch.object(bot, 'telegram') as telegram, patch.object(bot, 'admin_panel') as render:
                bot.handle_callback({}, self.admin_callback(data))
                render.assert_not_called()
                self.assertEqual(telegram.call_args.args[1]['text'], 'Раздел недоступен. Откройте /admin.')

    def test_old_refresh_opens_overview_and_repeated_refresh_is_harmless(self):
        def telegram_response(method, data):
            if method == 'editMessageText':
                raise bot.TelegramAPIError(method, 400, 'Bad Request: message is not modified')
            return {}
        with patch.object(bot, 'ADMIN_IDS', {'1'}), \
                patch.object(bot, 'telegram', side_effect=telegram_response) as telegram:
            bot.handle_callback({}, self.admin_callback('admin:refresh'))
        edit = next(call.args[1] for call in telegram.call_args_list if call.args[0] == 'editMessageText')
        self.assertIn('📊 <b>Статистика</b>', edit['text'])


class PrivacyDataTests(DatabaseCase):
    def test_delete_user_data_removes_profile_subscriptions_queue_and_cooldown(self):
        storage.set_subscriptions(self.db, 2, {A})
        created_at = datetime.now(timezone.utc).isoformat()
        selection = A.rsplit('|', 1)
        with storage._connection(self.db) as connection:
            for chat_id in ('1', '2'):
                cursor = connection.execute(
                    """INSERT INTO notification_outbox(event_id, chat_id, payload_json, created_at)
                    VALUES (?, ?, ?, ?)""",
                    (f'event-{chat_id}', chat_id,
                     json.dumps({'method': 'sendMessage', 'chat_id': chat_id, 'message': 'Тест'}), created_at),
                )
                connection.execute(
                    "INSERT INTO notification_subscriptions(notification_id, excursion_key, mode) VALUES (?, ?, ?)",
                    (cursor.lastrowid, *selection),
                )
                connection.execute(
                    "INSERT INTO chat_cooldowns(chat_id, until_epoch) VALUES (?, ?)",
                    (chat_id, time.time() + 60),
                )

        self.assertTrue(storage.delete_user_data(self.db, 1))
        with storage._connection(self.db) as connection:
            self.assertIsNone(connection.execute("SELECT 1 FROM users WHERE chat_id = '1'").fetchone())
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM subscriptions WHERE chat_id = '1'").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM notification_outbox WHERE chat_id = '1'").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM notification_subscriptions").fetchone()[0], 1)
            self.assertIsNone(connection.execute("SELECT 1 FROM chat_cooldowns WHERE chat_id = '1'").fetchone())
            self.assertIsNotNone(connection.execute("SELECT 1 FROM users WHERE chat_id = '2'").fetchone())
            self.assertEqual(storage.get_subscriptions(self.db, 2), {A})
        self.assertFalse(storage.delete_user_data(self.db, 1))

    def test_privacy_command_returns_page_link_and_delete_instructions(self):
        with patch.object(bot, 'STATUS_WEB_URL', 'https://example.test'):
            with patch.object(bot, 'send_message') as send:
                bot.handle_update({}, {'message': {
                    'chat': {'id': 1, 'type': 'private'}, 'text': '/privacy',
                }})
        message = send.call_args.args[1]
        self.assertIn('https://example.test/privacy', message)
        self.assertIn('/delete_me', message)

    def test_delete_me_command_removes_user_and_confirms_limits(self):
        with patch.object(bot, 'send_message') as send:
            bot.handle_update({}, {'message': {
                'chat': {'id': 1, 'type': 'private'}, 'text': '/delete_me',
            }})
        self.assertEqual(storage.get_subscriptions(self.db, 1), set())
        with storage._connection(self.db) as connection:
            self.assertIsNone(connection.execute("SELECT 1 FROM users WHERE chat_id = '1'").fetchone())
        self.assertIn('архивные копии', send.call_args.args[1])


class NotificationTests(DatabaseCase):
    def test_claim_cancels_stale_backlog_in_bounded_batches_without_claiming_it(self):
        now = time.time()
        created_at = datetime.fromtimestamp(now, timezone.utc).isoformat(timespec='seconds')
        stale_count = storage.OUTBOX_VALIDATION_BATCH_SIZE * 2 + 5
        storage.save_statuses(self.db, {
            KEY: {'state': 'available', 'slots': [SLOT], 'availability_version': 'fresh-version',
                  'checked_epoch': now},
        })
        with storage._connection(self.db) as connection, storage._transaction(connection):
            for number in range(stale_count):
                connection.execute(
                    """INSERT INTO notification_outbox
                        (event_id, chat_id, payload_json, created_at, status_key, kind, version, expires_at)
                    VALUES (?, '1', ?, ?, 'stale|group', 'availability', 'old', ?)""",
                    (f'stale-{number}', json.dumps({'method': 'sendMessage', 'chat_id': '1', 'message': 'old'}),
                     created_at, now - 1),
                )
            cursor = connection.execute(
                """INSERT INTO notification_outbox
                    (event_id, chat_id, payload_json, created_at, status_key, kind, version, expires_at)
                VALUES ('fresh-event', '1', ?, ?, ?, 'availability', 'fresh-version', ?)""",
                (json.dumps({'method': 'sendMessage', 'chat_id': '1', 'message': 'fresh'}),
                 created_at, KEY, now + storage.AVAILABILITY_TTL),
            )
            connection.execute(
                """INSERT INTO notification_subscriptions(notification_id, excursion_key, mode)
                VALUES (?, ?, 'group')""",
                (cursor.lastrowid, A.rsplit('|', 1)[0]),
            )
            fresh_id = cursor.lastrowid

        self.assertIsNone(storage.claim_notification(self.db, now))
        self.assertEqual(
            sum(row['state'] == 'cancelled' for row in self.rows()),
            storage.OUTBOX_VALIDATION_BATCH_SIZE + 1,
        )
        self.assertIsNone(storage.claim_notification(self.db, now))
        self.assertEqual(
            sum(row['state'] == 'cancelled' for row in self.rows()),
            storage.OUTBOX_VALIDATION_BATCH_SIZE * 2 + 2,
        )
        claimed = storage.claim_notification(self.db, now)
        self.assertEqual(claimed['id'], fresh_id)
        self.assertEqual(sum(row['state'] == 'cancelled' for row in self.rows()), stale_count)

    def test_get_statuses_can_read_only_the_requested_keys(self):
        first = {KEY: {'state': 'available', 'slots': [SLOT]}, 'other|group': {'state': 'none', 'slots': []}}
        storage.save_statuses(self.db, first)

        all_statuses = storage.get_statuses(self.db)
        selected = storage.get_statuses(self.db, {KEY})

        self.assertEqual(selected, {KEY: all_statuses[KEY]})
        self.assertEqual(storage.get_statuses(self.db, set()), {})

    def test_401_pauses_entire_queue_then_recovers_and_cancels_expired(self):
        now = time.time()
        with patch.object(bot.time, 'time', return_value=now):
            for chat in (2, 3):
                storage.set_subscriptions(self.db, chat, {A})
            self.enqueue()
            with storage._connection(self.db) as connection:
                connection.execute('UPDATE notification_outbox SET expires_at = ? WHERE chat_id = ?', (now + 10, '3'))
            with patch.object(bot, 'send_message', side_effect=bot.TelegramAPIError('sendMessage', 401, 'Unauthorized')) as send:
                self.assertFalse(bot.deliver_one_notification())
                for _ in range(3):
                    self.assertFalse(bot.deliver_one_notification())
                self.assertEqual(send.call_count, 1)
            self.assertEqual([row['state'] for row in self.rows()], ['pending'] * 3)
            self.assertEqual(bot.service_progress()['telegram_delivery']['state'], 'auth_error')
        with patch.object(bot.time, 'time', return_value=now + 31), patch.object(bot, 'telegram', return_value={'ok': True}) as api:
            with patch.object(bot, 'send_message') as send:
                self.assertTrue(bot.deliver_one_notification())
                self.assertTrue(bot.deliver_one_notification())
                self.assertFalse(bot.deliver_one_notification())
                self.assertEqual(send.call_count, 2)
            api.assert_called_once_with('getMe')
        self.assertEqual([row['state'] for row in self.rows()], ['sent', 'sent', 'cancelled'])
        self.assertEqual(bot.TELEGRAM_DELIVERY['state'], 'running')

    def test_401_failed_probe_keeps_all_tasks_pending(self):
        self.enqueue()
        bot.TELEGRAM_DELIVERY.update(state='auth_error', pause_until=0)
        with patch.object(bot, 'telegram', side_effect=bot.TelegramAPIError('getMe', 401, 'Unauthorized')):
            self.assertFalse(bot.deliver_one_notification())
        self.assertEqual(self.rows()[0]['attempts'], 0)
        self.assertEqual(self.rows()[0]['state'], 'pending')

    def test_delayed_notification_preserves_source_slots_after_their_start_time(self):
        start = datetime(2099, 1, 1, 14, tzinfo=bot.MOSCOW).timestamp()
        later = {**SLOT, 'time': '14:10'}
        for slots in ([SLOT, later], [SLOT]):
            with self.subTest(slots=slots), patch.object(bot.time, 'time', return_value=start - 60):
                self.enqueue(event=str(len(slots)), slots=slots)
            with patch.object(bot.time, 'time', return_value=start), patch.object(bot, 'send_message') as send:
                self.assertTrue(bot.deliver_one_notification())
                send.assert_called_once()
                self.assertIn('14:00', send.call_args.args[1])
                if len(slots) == 2:
                    self.assertIn('14:10', send.call_args.args[1])
            self.assertEqual(self.rows()[-1]['state'], 'sent')

    def test_closed_and_monitoring_error_notifications_keep_delivery(self):
        for state, error_event in (('none', None), ('error', 'incident')):
            with self.subTest(state=state):
                storage.set_monitoring_error_notifications(self.db, 1, True)
                self.enqueue(state=state, event='closed' if state == 'none' else None, slots=[], error_event=error_event)
                with patch.object(bot, 'send_message') as send:
                    self.assertTrue(bot.deliver_one_notification())
                    send.assert_called_once()
                self.assertEqual(self.rows()[-1]['state'], 'sent')

    def test_temporary_monitoring_error_keeps_pending_availability_message(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        self.scan({'state': 'error', 'detail': 'temporary failure'})
        with patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            self.assertIn('01.01.2099 · 14:00', send.call_args.args[1])
            self.assertIn('01.01.2099 · 14:00 · мест: 3', send.call_args.args[1])
            self.assertIn('14:00', send.call_args.args[1])
        self.assertEqual(self.rows()[0]['state'], 'sent')

    def test_stale_availability_waits_for_priority_refresh_and_same_result_sends_once(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        now = time.time()
        status = storage.get_statuses(self.db)[KEY]
        status.update(checked_epoch=now - 125, completed_epoch=now - 125,
                      last_success_epoch=now - 125)
        storage.save_statuses(self.db, {KEY: status})
        self.state['statuses'][KEY] = status
        bot.SITE_FAST_URLS.add(URL)
        original_expiry = self.rows()[0]['expires_at']

        with patch.object(bot, '_request_priority_site_check', create=True) as request, \
                patch.object(bot.time, 'time', return_value=now + 1), \
                patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            request.assert_called_once_with(URL)
            send.assert_not_called()

        waiting = self.rows()[0]
        self.assertEqual(waiting['state'], 'pending')
        self.assertEqual(waiting['available_at'], waiting['expires_at'])
        self.assertEqual(waiting['expires_at'], original_expiry)

        storage.initialize_database(self.db, self.root / 'state.json', [])
        self.assertEqual(bot._schedule_waiting_notification_checks([self.route], self.state), {URL})
        self.scan({'state': 'available', 'slots': [SLOT]})
        with patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            self.assertFalse(bot.deliver_one_notification())
            send.assert_called_once()
        with storage._connection(self.db) as connection:
            self.assertEqual(connection.execute('SELECT COUNT(*) FROM availability_history').fetchone()[0], 1)
        self.assertEqual(self.rows()[0]['state'], 'sent')

    def test_stale_availability_survives_temporary_error_until_fresh_confirmation(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        status = storage.get_statuses(self.db)[KEY]
        old_success = time.time() - 125
        status.update(checked_epoch=old_success, completed_epoch=old_success, last_success_epoch=old_success)
        storage.save_statuses(self.db, {KEY: status})
        self.state['statuses'][KEY] = status
        bot.SITE_FAST_URLS.add(URL)
        with patch.object(bot, '_request_priority_site_check', create=True), \
                patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            self.scan({'state': 'error', 'detail': 'Временная ошибка'})
            self.assertEqual(self.rows()[0]['state'], 'pending')
            self.assertEqual(self.rows()[0]['available_at'], self.rows()[0]['expires_at'])
            self.scan({'state': 'available', 'slots': [SLOT]})
            self.assertTrue(bot.deliver_one_notification())
            send.assert_called_once()

    def test_unsubscribe_cancels_refresh_waiting_notification(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        status = storage.get_statuses(self.db)[KEY]
        old_success = time.time() - 125
        status.update(checked_epoch=old_success, completed_epoch=old_success, last_success_epoch=old_success)
        storage.save_statuses(self.db, {KEY: status})
        self.state['statuses'][KEY] = status
        bot.SITE_FAST_URLS.add(URL)
        with patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            storage.set_subscriptions(self.db, 1, set())
            self.assertFalse(storage.notification_refresh_status_keys(self.db))
            self.assertFalse(bot.deliver_one_notification())
            send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_expired_refresh_waiting_notification_is_cancelled(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        status = storage.get_statuses(self.db)[KEY]
        old_success = time.time() - 125
        status.update(checked_epoch=old_success, completed_epoch=old_success, last_success_epoch=old_success)
        storage.save_statuses(self.db, {KEY: status})
        self.state['statuses'][KEY] = status
        bot.SITE_FAST_URLS.add(URL)
        with patch.object(bot, '_request_priority_site_check'):
            self.assertTrue(bot.deliver_one_notification())
        expiry = self.rows()[0]['expires_at']
        self.assertIsNone(storage.claim_notification(self.db, expiry + 1))
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_stale_digest_refresh_merges_latest_slot_state(self):
        for result in ({'state': 'available', 'slots': [{**SLOT, 'seats': 2}]},
                       {'state': 'none', 'slots': []}):
            with self.subTest(result=result):
                database = self.root / f"{result['state']}.sqlite3"
                storage.initialize_database(database, self.root / 'missing.json', [])
                with patch.object(bot, 'DATABASE_FILE', database):
                    state = {'statuses': {}}
                    self.route = bot.catalog_booking_routes()[0]
                    storage.set_subscriptions(database, 1, {A, B})
                    with patch.object(bot, 'fetch_page', return_value=(('', 'group'),
                            {'state': 'available', 'slots': [SLOT]})):
                        bot._check_site_route(self.route, 0, state, 60)
                    current = storage.get_statuses(database)[KEY]
                    old_success = time.time() - 125
                    current.update(checked_epoch=old_success, completed_epoch=old_success,
                                   last_success_epoch=old_success)
                    storage.save_statuses(database, {KEY: current})
                    state['statuses'][KEY] = current
                    bot.SITE_FAST_URLS.add(URL)
                    with patch.object(bot, '_request_priority_site_check', create=True), \
                            patch.object(bot, 'send_rich_message') as send:
                        self.assertTrue(bot.deliver_one_notification())
                        with patch.object(bot, 'fetch_page', return_value=(('', 'group'), result)):
                            bot._check_site_route(self.route, 0, state, 60)
                        self.assertTrue(bot.deliver_one_notification())
                        with storage._connection(database) as connection:
                            rows = [dict(row) for row in connection.execute(
                                'SELECT * FROM notification_outbox ORDER BY id')]
                        self.assertEqual(len(rows), 1)
                        self.assertEqual(rows[0]['state'], 'sent')
                        self.assertEqual(send.call_count, 1)
                        if result['state'] == 'none':
                            self.assertIn('14:00', send.call_args.args[1])
                            self.assertIn(
                                '01.01.2099 · 14:00 · мест нет (было 3)',
                                send.call_args.args[1],
                            )
                        else:
                            self.assertIn(
                                '01.01.2099 · 14:00 · мест: 3 → 2',
                                send.call_args.args[1],
                            )

    def test_admin_channel_recipient_is_revalidated_and_never_redirected(self):
        payload = {'state': 'available', 'slots': [SLOT], 'checked_epoch': time.time()}
        message = {'method': 'sendRichMessage', 'chat_id': '-old', 'message': ''}
        with patch.object(bot, 'TELEGRAM_ADMIN_CHANNEL_ID', '-old'):
            storage.save_status_and_enqueue(self.db, KEY, payload, 'channel-event', set(),
                                            lambda *args: {}, admin_channel_messages={'-old': message})
        with patch.object(bot, 'TELEGRAM_ADMIN_CHANNEL_ID', '-new'), \
                patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')
        self.assertIn('канал', self.rows()[0]['last_error'].lower())

    def test_active_admin_channel_uses_outbox_recipient(self):
        payload = {'state': 'available', 'slots': [SLOT], 'checked_epoch': time.time()}
        message = {'method': 'sendRichMessage', 'chat_id': '-wrong', 'message': ''}
        with patch.object(bot, 'TELEGRAM_ADMIN_CHANNEL_ID', '-active'):
            storage.save_status_and_enqueue(self.db, KEY, payload, 'channel-event', set(),
                                            lambda *args: {}, admin_channel_messages={'-active': message})
            with patch.object(bot, 'send_rich_message') as send:
                self.assertTrue(bot.deliver_one_notification())
        self.assertEqual(send.call_args.args[0], '-active')

    def test_disabled_admin_channel_cancels_pending_delivery(self):
        payload = {'state': 'available', 'slots': [SLOT], 'checked_epoch': time.time()}
        message = {'method': 'sendRichMessage', 'chat_id': '-old', 'message': ''}
        with patch.object(bot, 'TELEGRAM_ADMIN_CHANNEL_ID', '-old'):
            storage.save_status_and_enqueue(self.db, KEY, payload, 'channel-event', set(),
                                            lambda *args: {}, admin_channel_messages={'-old': message})
        with patch.object(bot, 'TELEGRAM_ADMIN_CHANNEL_ID', ''), \
                patch.object(bot, 'send_rich_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_removed_admin_does_not_receive_queued_error(self):
        payload = {'state': 'error', 'slots': [], 'detail': 'Тест'}
        admin_message = {'method': 'sendMessage', 'chat_id': '99', 'message': 'Ошибка'}
        storage.save_status_and_enqueue(
            self.db, KEY, payload, None, set(), lambda *args: {}, error_event_id='incident',
            error_message_factory=lambda *args: {}, admin_messages={'99': admin_message},
        )
        with patch.object(bot, 'ADMIN_IDS', {'100'}), patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')
        self.assertIn('администратор', self.rows()[0]['last_error'].lower())

    def test_admin_all_preference_does_not_replace_personal_selection(self):
        third_url = 'https://museum.cbr.ru/excursions/third/reservation-group/'
        third_key = 'catalog:test:c|group'
        bot.CATALOG = copy.deepcopy(bot.CATALOG)
        bot.CATALOG['cities'][0]['excursions'].append(
            {'id': 'c', 'name': 'Третья экскурсия', 'reservation_urls': {'group': third_url}}
        )
        selected = {A, B, third_key}
        storage.set_subscriptions(self.db, 1, selected)
        third_route = next(route for route in bot.catalog_booking_routes() if route['url'] == third_url)
        storage.save_statuses(self.db, {third_route['status_key']: {'state': 'none', 'slots': []}})
        storage.set_admin_all_notifications(self.db, 1, True)
        for layout in ('table', 'vertical'):
            with self.subTest(layout=layout):
                storage.set_subscriptions(self.db, 1, selected, status_layout=layout)
                self.enqueue(event=f'admin-all-{layout}')
                with patch.object(bot, 'ADMIN_IDS', {'1'}), patch.object(bot, 'send_message') as send:
                    self.assertTrue(bot.deliver_one_notification())
                message = send.call_args.args[1]
                self.assertIn('Третья экскурсия', message)
                self.assertIn('Изменилось', message)

    def test_former_admin_keeps_full_personal_selection(self):
        third_url = 'https://museum.cbr.ru/excursions/third/reservation-group/'
        third_key = 'catalog:test:c|group'
        bot.CATALOG = copy.deepcopy(bot.CATALOG)
        bot.CATALOG['cities'][0]['excursions'].append(
            {'id': 'c', 'name': 'Третья экскурсия', 'reservation_urls': {'group': third_url}}
        )
        selected = {A, B, third_key}
        storage.set_subscriptions(self.db, 1, selected)
        third_route = next(route for route in bot.catalog_booking_routes() if route['url'] == third_url)
        storage.save_statuses(self.db, {third_route['status_key']: {'state': 'none', 'slots': []}})
        storage.set_admin_all_notifications(self.db, 1, True)
        self.enqueue(event='former-admin')
        with patch.object(bot, 'ADMIN_IDS', set()), patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        self.assertIn('Третья экскурсия', send.call_args.args[1])

    def test_admin_all_personal_summary_is_retained_after_429(self):
        third_url = 'https://museum.cbr.ru/excursions/third/reservation-group/'
        third_key = 'catalog:test:c|group'
        bot.CATALOG = copy.deepcopy(bot.CATALOG)
        bot.CATALOG['cities'][0]['excursions'].append(
            {'id': 'c', 'name': 'Третья экскурсия', 'reservation_urls': {'group': third_url}}
        )
        selected = {A, B, third_key}
        storage.set_subscriptions(self.db, 1, selected, status_layout='table')
        third_route = next(route for route in bot.catalog_booking_routes() if route['url'] == third_url)
        storage.save_statuses(self.db, {third_route['status_key']: {'state': 'none', 'slots': []}})
        storage.set_admin_all_notifications(self.db, 1, True)
        self.enqueue(event='admin-all-429')
        with patch.object(bot, 'ADMIN_IDS', {'1'}), patch.object(bot, 'send_message',
                side_effect=bot.TelegramAPIError('sendMessage', 429, 'pause', {'retry_after': 30})):
            self.assertTrue(bot.deliver_one_notification())
        now = time.time()
        with patch.object(bot.time, 'time', return_value=now + 65), \
                patch.object(bot, 'ADMIN_IDS', {'1'}), patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        self.assertEqual(send.call_args.args[0], '1')
        self.assertIn('Третья экскурсия', send.call_args.args[1])

    def test_priority_refresh_is_scheduled_only_for_requested_url(self):
        other = {**self.route, 'url': URL + 'second/', 'status_key': KEY + '-second'}
        bot._request_priority_site_check(URL)
        scheduled_urls = bot._schedule_requested_priority_routes([self.route, other], self.state)
        self.assertEqual(scheduled_urls, {URL})
        entries = [item[2]['url'] for item in bot.SITE_ROUTE_QUEUE.queue]
        self.assertEqual(entries, [URL])

    def test_priority_refresh_obeys_existing_site_backoff(self):
        bot.SITE_RETRY_AFTER[URL] = time.monotonic() + 60
        bot._request_priority_site_check(URL)
        self.assertEqual(bot._schedule_requested_priority_routes([self.route], self.state), {URL})
        self.assertTrue(bot.SITE_ROUTE_QUEUE.empty())
        self.assertNotIn(URL, bot.SITE_SCHEDULED)

    def test_appeared_persisted_claimed_and_sent(self):
        self.assertEqual(self.scan({'state': 'available', 'slots': [SLOT]}), 'available')
        self.assertEqual(storage.get_statuses(self.db)[KEY]['slots'], [SLOT])
        self.assertEqual(self.rows()[0]['state'], 'pending')
        with patch.object(bot, 'send_rich_message') as telegram:
            self.assertTrue(bot.deliver_one_notification())
            telegram.assert_called_once()
        row = self.rows()[0]
        self.assertEqual(row['state'], 'sent')
        self.assertTrue(row['sent_at'])

    def test_429_same_result_and_new_event_obey_chat_pause(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        with patch.object(bot, 'send_rich_message', side_effect=bot.TelegramAPIError('sendRichMessage', 429, 'pause', {'retry_after': 60})):
            bot.deliver_one_notification()
        version = storage.get_statuses(self.db)[KEY]['availability_version']
        self.scan({'state': 'available', 'slots': [SLOT]})
        self.assertEqual(storage.get_statuses(self.db)[KEY]['availability_version'], version)
        # A second event on another page is created after the 429.
        bot.CATALOG = copy.deepcopy(bot.CATALOG)
        second_url = URL + '?second'
        bot.CATALOG['cities'][0]['excursions'][1]['reservation_urls']['group'] = second_url
        second = next(route for route in bot.catalog_booking_routes() if route['url'] == second_url)
        with patch.object(bot, 'fetch_page', return_value=(('', 'group'), {'state': 'available', 'slots': [SLOT]})):
            bot._check_site_route(second, 0, self.state, 900)
        self.assertIsNone(storage.claim_notification(self.db, time.time() + 1))
        with patch.object(bot.time, 'time', return_value=time.time() + 65), patch.object(bot, 'send_rich_message') as telegram:
            self.assertTrue(bot.deliver_one_notification())
            self.assertTrue(bot.deliver_one_notification())
            self.assertEqual(telegram.call_count, 2)

    def test_stop_cancels(self):
        self.enqueue()
        with patch.object(bot, 'show_subscription_panel'):
            bot.handle_update({}, {'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/stop'}})
        self.assertIsNone(storage.claim_notification(self.db, time.time()))
        self.assertEqual(self.rows()[0]['state'], 'cancelled')
        self.assertFalse(self.rows()[0]['sent_at'])

    def test_shared_url_keeps_event_after_one_unsubscribe(self):
        self.enqueue()
        storage.set_subscriptions(self.db, 1, {B})
        self.assertIsNotNone(storage.claim_notification(self.db, time.time()))

    def test_new_availability_cancels_previous_even_when_state_returns(self):
        self.enqueue(event='first')
        self.enqueue(state='none', slots=[], event='second')
        self.enqueue(event='third')
        claimed = storage.claim_notification(self.db, time.time())
        self.assertEqual(claimed['id'], self.rows()[2]['id'])
        self.assertEqual([row['state'] for row in self.rows()], ['cancelled', 'cancelled', 'processing'])

    def test_error_opt_out_does_not_cancel_admin_delivery(self):
        storage.set_monitoring_error_notifications(self.db, 1, True)
        self.enqueue(state='error', event=None, error_event='err',
                     admins={'99': {'method': 'sendMessage', 'chat_id': '99', 'message': 'admin'}})
        storage.set_monitoring_error_notifications(self.db, 1, False)
        claimed = storage.claim_notification(self.db, time.time())
        self.assertEqual(claimed['chat_id'], '99')
        self.assertEqual(self.rows()[0]['state'], 'cancelled')
        with patch.object(bot, 'ADMIN_IDS', {'99'}), patch.object(bot, 'send_message') as telegram:
            storage.retry_notification(self.db, claimed['id'], 1, 'temporary')
            with patch.object(bot.time, 'time', return_value=time.time() + 10):
                bot.deliver_one_notification()
            telegram.assert_called_once_with('99', 'admin')

    def test_error_recovery_cancels_incident_messages(self):
        storage.set_monitoring_error_notifications(self.db, 1, True)
        self.enqueue(state='error', event=None, error_event='err',
                     admins={'99': {'method': 'sendMessage', 'chat_id': '99', 'message': 'admin'}})
        self.enqueue(event=None)
        self.assertIsNone(storage.claim_notification(self.db, time.time()))
        self.assertEqual({row['state'] for row in self.rows()}, {'cancelled'})

    def test_user_error_recovery_after_claim_cancels_before_send(self):
        storage.set_monitoring_error_notifications(self.db, 1, True)
        self.enqueue(state='error', event=None, error_event='incident')
        original_claim = storage.claim_notification

        def claim_then_recover(*args, **kwargs):
            notification = original_claim(*args, **kwargs)
            if notification is not None:
                storage.save_statuses(self.db, {KEY: {'state': 'none', 'slots': []}})
            return notification

        with patch.object(storage, 'claim_notification', side_effect=claim_then_recover), \
                patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_user_error_opt_out_after_claim_cancels_before_send(self):
        storage.set_monitoring_error_notifications(self.db, 1, True)
        self.enqueue(state='error', event=None, error_event='incident')
        original_claim = storage.claim_notification

        def claim_then_opt_out(*args, **kwargs):
            notification = original_claim(*args, **kwargs)
            if notification is not None:
                storage.set_monitoring_error_notifications(self.db, 1, False)
            return notification

        with patch.object(storage, 'claim_notification', side_effect=claim_then_opt_out), \
                patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_admin_error_recovery_after_claim_cancels_before_send(self):
        self.enqueue(state='error', event=None, error_event='incident',
                     admins={'99': {'method': 'sendMessage', 'chat_id': '99', 'message': 'admin'}})
        original_claim = storage.claim_notification

        def claim_then_recover(*args, **kwargs):
            notification = original_claim(*args, **kwargs)
            if notification is not None:
                storage.save_statuses(self.db, {KEY: {'state': 'none', 'slots': []}})
            return notification

        with patch.object(bot, 'ADMIN_IDS', {'99'}), \
                patch.object(storage, 'claim_notification', side_effect=claim_then_recover), \
                patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
        send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_error_threshold_and_same_incident_survive_recheck(self):
        storage.set_monitoring_error_notifications(self.db, 1, True)
        self.scan({'state': 'error', 'detail': 'timeout'})
        self.scan({'state': 'error', 'detail': 'timeout'})
        self.assertFalse(self.rows())
        self.scan({'state': 'error', 'detail': 'timeout'})
        version = storage.get_statuses(self.db)[KEY]['incident_version']
        self.scan({'state': 'unknown', 'detail': 'format'})
        self.assertEqual(storage.get_statuses(self.db)[KEY]['incident_version'], version)
        self.assertEqual(len(self.rows()), 1)
        self.assertIsNotNone(storage.claim_notification(self.db, time.time()))

    def test_error_unsubscribe_cancels(self):
        storage.set_monitoring_error_notifications(self.db, 1, True)
        self.enqueue(state='error', event=None, error_event='err')
        storage.set_subscriptions(self.db, 1, set())
        self.assertIsNone(storage.claim_notification(self.db, time.time()))

    def test_permanent_failure_is_terminal(self):
        self.enqueue()
        with patch.object(bot, 'send_message', side_effect=bot.TelegramAPIError('sendMessage', 400, 'bad request')):
            bot.deliver_one_notification()
        self.assertEqual(self.rows()[0]['state'], 'failed')
        self.assertIn('400', self.rows()[0]['last_error'])
        self.assertIsNone(storage.claim_notification(self.db, time.time() + 60))

    def test_restart_preserves_lease_and_cooldown(self):
        self.enqueue()
        claimed = storage.claim_notification(self.db, time.time(), lease_seconds=1)
        storage.initialize_database(self.db, self.root / 'state.json', [])
        self.assertIsNone(storage.claim_notification(self.db, time.time()))
        reclaimed = storage.claim_notification(self.db, time.time() + 2)
        self.assertEqual(claimed['id'], reclaimed['id'])
        storage.retry_notification(self.db, claimed['id'], 2, '429', 90)
        storage.initialize_database(self.db, self.root / 'state.json', [])
        self.assertIsNone(storage.claim_notification(self.db, time.time() + 10))

    def test_mixed_queue_preserves_expiry_lease_cooldown_and_ready_order(self):
        now = time.time()
        for event in ('stale', 'expired', 'leased', 'cooldown'):
            self.enqueue(event=event)
        with storage._connection(self.db) as connection:
            connection.execute("UPDATE notification_outbox SET version = 'old' WHERE event_id = 'stale'")
            connection.execute("UPDATE notification_outbox SET expires_at = ? WHERE event_id = 'expired'", (now - 1,))
            connection.execute("""UPDATE notification_outbox SET state = 'processing', lease_until = ?
                WHERE event_id = 'leased'""", (now + 60,))
            connection.execute("INSERT INTO users(chat_id, created_at, updated_at) VALUES ('2', '', '')")
            connection.execute("INSERT INTO subscriptions(chat_id, excursion_key, mode, created_at) VALUES ('2', ?, 'group', '')", (A.split('|')[0],))
            cursor = connection.execute("""INSERT INTO notification_outbox
                (event_id, chat_id, payload_json, created_at, status_key, kind, version, expires_at)
                SELECT 'ready', '2', ?, ?, ?, 'availability',
                    json_extract(statuses.payload_json, '$.availability_version'), ?
                    FROM statuses WHERE excursion_key = ? AND mode = 'group'""",
                (json.dumps({'method': 'sendMessage', 'chat_id': '2', 'message': 'ready'}),
                 datetime.now(timezone.utc).isoformat(), KEY, now + 300, KEY.rsplit('|', 1)[0]))
            ready_id = cursor.lastrowid
            connection.execute("INSERT INTO notification_subscriptions VALUES (?, ?, 'group')", (ready_id, A.split('|')[0]))
            connection.execute("INSERT INTO chat_cooldowns(chat_id, until_epoch) VALUES ('1', ?)", (now + 60,))
        claimed = storage.claim_notification(self.db, now)
        self.assertEqual(claimed['chat_id'], '2')
        self.assertEqual([row['state'] for row in self.rows()],
                         ['cancelled', 'cancelled', 'processing', 'pending', 'processing'])

    def test_delivery_rechecks_version_after_claim(self):
        self.enqueue()
        original_claim = storage.claim_notification

        def claim_then_change(database, now, lease_seconds=60, **kwargs):
            notification = original_claim(database, now, lease_seconds, **kwargs)
            if notification:
                current = storage.get_statuses(database)[KEY]
                current['last_availability'] = {'state': 'available', 'slots': [{**SLOT, 'seats': 2}]}
                current['state'] = 'available'
                current['slots'] = [{**SLOT, 'seats': 2}]
                current['availability_version'] = 'new-version'
                storage.save_statuses(database, {KEY: current})
            return notification

        with patch.object(storage, 'claim_notification', side_effect=claim_then_change), \
                patch.object(bot, 'send_message') as send:
            self.assertTrue(bot.deliver_one_notification())
            send.assert_not_called()
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_expiry_cancels_without_telegram(self):
        self.enqueue()
        self.assertIsNone(storage.claim_notification(self.db, time.time() + storage.AVAILABILITY_TTL + 1))
        self.assertEqual(self.rows()[0]['state'], 'cancelled')

    def test_status_and_queue_rollback_together(self):
        with self.assertRaises(RuntimeError):
            storage.save_status_and_enqueue(self.db, KEY, {'state': 'none'}, 'e', {A},
                                            lambda *args: (_ for _ in ()).throw(RuntimeError('factory failed')))
        self.assertFalse(storage.get_statuses(self.db))
        self.assertFalse(self.rows())

    def test_backup_restore_and_retention(self):
        self.enqueue()
        claimed = storage.claim_notification(self.db, time.time())
        storage.finish_notification(self.db, claimed['id'])
        storage.mark_update_processed(self.db, 123)
        backup = self.root / 'backup.sqlite3'
        storage.backup_database(self.db, backup)
        restored = self.root / 'restored.sqlite3'
        storage.backup_database(backup, restored)
        storage.initialize_database(restored, self.root / 'missing.json', [])
        self.assertEqual(storage.get_subscriptions(restored, 1), {A, B})
        self.assertEqual(storage.get_statuses(restored), storage.get_statuses(self.db))
        with closing(sqlite3.connect(restored)) as connection, connection:
            self.assertEqual(connection.execute('PRAGMA integrity_check').fetchone()[0], 'ok')
            self.assertEqual(connection.execute('SELECT state FROM notification_outbox').fetchone()[0], 'sent')
        removed = storage.cleanup_database(self.db, time.time() + 31 * 86400)
        self.assertEqual(removed, {'outbox': 1, 'processed_updates': 1})
        previous = storage.restore_database(backup, self.db)
        self.assertTrue(previous.is_file())
        self.assertTrue(storage.is_update_processed(self.db, 123))
        self.assertEqual(self.rows()[0]['state'], 'sent')
        with self.assertRaises(ValueError):
            storage.backup_database(self.db, backup)

    def test_settings_conflict_and_paused_load_save_contract(self):
        bot.CATALOG = copy.deepcopy(bot.CATALOG)
        bot.CATALOG['cities'][0]['suspended'] = True
        deleted = 'catalog:deleted:old|individual'
        storage.set_subscriptions(self.db, 1, {A, deleted})
        with patch.object(bot, 'authenticate_miniapp_init_data', return_value='1'):
            loaded = bot.process_miniapp_request({'action': 'load'})
            self.assertEqual(set(loaded['subscriptions']), {A, deleted})
            self.assertEqual(sum(len(item['paused_modes']) for item in loaded['excursions']), 2)
            request = {'action': 'save', 'settings_version': loaded['settings_version'], 'subscriptions': [A]}
            saved = bot.process_miniapp_request(request)
            self.assertEqual(saved.keys(), loaded.keys())
            self.assertEqual(saved['subscriptions'], [A])
            with self.assertRaises(storage.SettingsConflictError):
                bot.process_miniapp_request({**request, 'subscriptions': []})
            self.assertEqual(bot.process_miniapp_request({'action': 'load'})['subscriptions'], [A])

    def test_settings_panel_separates_active_and_paused_subscriptions(self):
        bot.CATALOG = {
            'updated_at': '2026-12-09T00:00:00+00:00', 'cities': [
                {'code': 'active', 'name': 'Действующий город', 'excursion_count': 1, 'excursions': [
                    {'id': 'a', 'name': 'Действующая экскурсия', 'reservation_urls': {'group': URL}},
                ]},
                {'code': 'paused', 'name': 'Приостановленный город', 'suspended': True, 'excursion_count': 1,
                 'excursions': [
                    {'id': 'b', 'name': 'Приостановленная экскурсия', 'reservation_urls': {'group': URL + '?paused'}},
                 ]},
            ],
        }
        active = 'catalog:active:a|group'
        missing_mode = 'catalog:active:a|individual'
        suspended_branch = 'catalog:paused:b|group'
        deleted = 'catalog:retired:gone|group'
        selected = {active, missing_mode, suspended_branch, deleted}
        storage.set_subscriptions(self.db, 1, selected)

        storage.set_monitoring_error_notifications(self.db, 1, True)
        with patch.object(bot, 'send_message') as send:
            bot.handle_update({}, {'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/settings'}})
        panel = send.call_args.args[1]
        self.assertIn('Действующие подписки', panel)
        self.assertIn('Приостановленные подписки', panel)
        self.assertIn('Действующая экскурсия', panel)
        self.assertIn('Приостановленная экскурсия', panel)
        self.assertIn('catalog:retired:gone', panel)
        self.assertNotIn('Оповещения выключены', panel)

        for layout in ('table', 'vertical'):
            with self.subTest(layout=layout):
                storage.set_subscriptions(self.db, 1, selected, status_layout=layout)
                with patch.object(bot, 'send_rich_message') as send:
                    bot.handle_update({}, {'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/status'}})
                status = send.call_args.args[1]
                self.assertIn('Действующая экскурсия', status)
                self.assertIn('Подписка приостановлена', status)
                self.assertIn('Приостановленные подписки', status)
                self.assertIn('Временно не проводится', status)

        payload = bot.miniapp_catalog_payload('1')
        self.assertEqual(set(payload['subscriptions']), selected)
        active_item = next(item for item in payload['excursions'] if item['key'] == 'catalog:active:a')
        branch_item = next(item for item in payload['excursions'] if item['key'] == 'catalog:paused:b')
        deleted_item = next(item for item in payload['excursions'] if item['key'] == 'catalog:retired:gone')
        self.assertEqual(active_item['paused_modes'], ['individual'])
        self.assertEqual(branch_item['paused_modes'], ['group'])
        self.assertEqual(deleted_item['paused_modes'], ['group'])

    def test_miniapp_settings_load_and_save_return_one_settings_snapshot(self):
        storage.set_subscriptions(self.db, 1, {A}, status_layout='table')
        original_get = storage.get_user_settings_snapshot
        read_snapshots = []

        def read_then_change_layout(database_path, chat_id):
            snapshot = original_get(database_path, chat_id)
            read_snapshots.append(snapshot)
            storage.set_subscriptions(database_path, chat_id, {A}, status_layout='vertical')
            return snapshot

        with patch.object(bot, 'authenticate_miniapp_init_data', return_value='1'), \
                patch.object(storage, 'get_user_settings_snapshot', side_effect=read_then_change_layout), \
                patch.object(storage, 'get_user_status_layout', side_effect=AssertionError('separate layout read')):
            loaded = bot.process_miniapp_request({'action': 'load'})
        self.assertEqual(loaded['settings_version'], read_snapshots[0][1])
        self.assertEqual(loaded['status_layout'], 'table')

        with patch.object(bot, 'authenticate_miniapp_init_data', return_value='1'):
            current = bot.process_miniapp_request({'action': 'load'})
        original_save = storage.save_user_settings_snapshot
        save_snapshots = []

        def save_then_change_layout(
            database_path,
            chat_id,
            selections,
            revision,
            layout,
            mode,
            available,
            notify_on_closed,
        ):
            snapshot = original_save(
                database_path,
                chat_id,
                selections,
                revision,
                layout,
                mode,
                available,
                notify_on_closed,
            )
            save_snapshots.append(snapshot)
            storage.set_subscriptions(database_path, chat_id, selections, status_layout='vertical')
            return snapshot

        request = {
            'action': 'save', 'settings_version': current['settings_version'],
            'subscriptions': [A], 'status_layout': 'table',
            'availability_notification_mode': 'all_changes',
        }
        with patch.object(bot, 'authenticate_miniapp_init_data', return_value='1'), \
                patch.object(storage, 'save_user_settings_snapshot', side_effect=save_then_change_layout), \
                patch.object(storage, 'get_user_status_layout', side_effect=AssertionError('separate layout read')):
            saved = bot.process_miniapp_request(request)
        self.assertEqual(saved['settings_version'], save_snapshots[0][1])
        self.assertEqual(saved['status_layout'], 'table')
        self.assertEqual(saved['subscriptions'], [A])

    def test_all_cities_coverage_and_compact_compatibility(self):
        pending = bot.web_all_status_payload()
        self.assertEqual(pending['coverage']['problem_routes'], 1)
        self.assertEqual(pending['cities'][0]['availability_state'], 'unknown')
        self.assertEqual(pending['cities'][0]['available_excursion_count'], 0)
        self.scan({'state': 'none', 'slots': []})
        full = bot.web_all_status_payload()
        compact = bot.web_all_status_payload(compact=True)
        self.assertEqual(full['coverage'], compact['coverage'])
        self.assertEqual(full['coverage']['problem_routes'], 0)
        self.assertEqual(len(full['cities'][0]['excursions']), 2)
        self.assertEqual(compact['cities'][0]['excursions'], [])
        self.assertEqual(compact['cities'][0]['availability_state'], 'none')
        self.assertEqual(compact['cities'][0]['available_excursion_count'], 0)
        self.scan({'state': 'available', 'slots': [SLOT]})
        compact = bot.web_all_status_payload(compact=True)
        self.assertEqual(len(compact['cities'][0]['excursions']), 2)
        selected = bot.web_status_payload('test')['cities'][0]
        full = bot.web_all_status_payload()
        for city in (compact['cities'][0], full['cities'][0], selected):
            self.assertEqual(city['available_excursion_count'], 2)
            self.assertEqual(city['availability_state'], 'available')
        self.assertEqual(compact['cities'][0]['excursions'][0]['availability']['group']['booking_url'], URL)
        with patch.object(bot.time, 'time', return_value=time.time() + bot.STATUS_STALE_SECONDS + 1):
            stale = bot.web_all_status_payload(compact=True)
        self.assertEqual(stale['coverage']['problem_routes'], 1)
        self.assertFalse(stale['cities'][0]['excursions'])
        self.assertEqual(stale['cities'][0]['availability_state'], 'unknown')
        self.assertEqual(stale['cities'][0]['available_excursion_count'], 0)

    def test_scheduler_open_close_unsubscribe_fifo_and_retry(self):
        now = time.monotonic()
        bot.SITE_LAST_CHECKED[URL] = now - bot.SITE_FAST_REFRESH_SECONDS - 1
        bot.schedule_due_routes([self.route], self.state, True, {A})
        self.assertEqual(bot.SITE_FAST_URLS, {URL})
        self.assertEqual(bot.SITE_ROUTE_QUEUE.qsize(), 1)
        # The queued route changes back to ordinary at dequeue after the window closes.
        bot.schedule_due_routes([self.route], self.state, False, {A})
        self.assertFalse(bot.SITE_FAST_URLS)
        bot.SITE_SCHEDULED.clear()
        bot.SITE_ROUTE_QUEUE = bot.RouteQueue()
        bot.schedule_due_routes([self.route], self.state, True, set())
        self.assertTrue(bot.SITE_ROUTE_QUEUE.empty())
        ordinary = {**self.route, 'url': URL + '?ordinary', 'subscription_keys': {B}}
        fast = [{**self.route, 'url': URL + f'?fast={i}', 'subscription_keys': {A}} for i in range(100)]
        bot.schedule_due_routes(fast, self.state, True, {A})
        bot.schedule_due_routes([ordinary], self.state, True, {A})
        bot.schedule_due_routes(fast, self.state, True, {A})
        ordered = []
        for _ in range(101):
            priority, _, route, *_ = bot.SITE_ROUTE_QUEUE.get()
            bot.SITE_ROUTE_QUEUE.record_served(priority)
            ordered.append(route['url'])
        self.assertEqual(ordered[3], ordinary['url'])
        self.assertEqual(len(set(ordered)), 101)
        bot.SITE_RETRY_AFTER[URL] = time.monotonic() + 3600
        bot.SITE_LAST_CHECKED.clear()
        bot.schedule_due_routes([self.route], self.state, True, {A})
        self.assertTrue(bot.SITE_ROUTE_QUEUE.empty())
        with patch.object(bot, 'fetch_page') as fetch:
            self.assertEqual(bot._check_site_route(self.route, 0, self.state, 30), 'skipped')
            fetch.assert_not_called()

    def test_watch_window_boundaries(self):
        self.assertFalse(bot.is_watch_time(datetime(2026, 12, 8, 9, 59, tzinfo=bot.MOSCOW)))
        self.assertTrue(bot.is_watch_time(datetime(2026, 12, 8, 10, 0, tzinfo=bot.MOSCOW)))
        self.assertTrue(bot.is_watch_time(datetime(2026, 12, 8, 17, 59, tzinfo=bot.MOSCOW)))
        self.assertFalse(bot.is_watch_time(datetime(2026, 12, 8, 18, 0, tzinfo=bot.MOSCOW)))

    def test_worker_rechecks_interval_for_already_queued_fast_route(self):
        bot.SITE_LAST_CHECKED[URL] = time.monotonic() - bot.SITE_FAST_REFRESH_SECONDS - 1
        bot.schedule_due_routes([self.route], self.state, True, {A})
        item = bot.SITE_ROUTE_QUEUE.get()
        bot.schedule_due_routes([self.route], self.state, False, {A})
        ordinary_interval = bot.configured_site_interval(datetime.fromtimestamp(time.time(), bot.MOSCOW))
        with patch.object(bot.SITE_ROUTE_QUEUE, 'get', side_effect=[item, RuntimeError('end of fixture')]), patch.object(bot, '_check_site_route', return_value='skipped') as check:
            with self.assertRaisesRegex(RuntimeError, 'end of fixture'):
                bot._site_queue_worker()
            self.assertEqual(check.call_args.args[1], ordinary_interval)
            self.assertEqual(check.call_args.args[3], ordinary_interval)

    def test_unchanged_legacy_status_does_not_create_update_summary(self):
        legacy = {'state': 'available', 'slots': [SLOT], 'checked_at': '01.12.2026 10:00:00'}
        storage.save_statuses(self.db, {KEY: legacy})
        self.state['statuses'][KEY] = legacy
        self.scan({'state': 'available', 'slots': [SLOT]})
        self.assertFalse(self.rows())

    def test_progress_startup_idle_delayed_and_telegram_pause(self):
        now = time.time()
        with patch.object(bot, 'SERVICE_STARTED', now), patch.object(bot, 'OUTBOX_HEARTBEAT', now), patch.dict(bot.SCHEDULER, last_scan_epoch=0), patch.dict(bot.TELEGRAM_POLL, state='running', last_success_epoch=now):
            self.assertEqual(bot.service_progress()['state'], 'starting')
            self.scan({'state': 'none', 'slots': []})
            self.assertEqual(bot.service_progress()['state'], 'idle')
            bot.SITE_ACTIVE_SINCE[URL] = now - 61
            self.assertFalse(bot.service_progress()['progress_ok'])
            bot.SITE_ACTIVE_SINCE.clear()
            bot.SITE_ENQUEUED[URL] = now - 121
            bot.SITE_FAST_URLS.add(URL)
            self.assertEqual(bot.service_progress()['state'], 'delayed')
            bot.SITE_ENQUEUED.clear()
            bot.SITE_FAST_URLS.clear()
            bot.TELEGRAM_POLL.update(state='paused', pause_until=now + 600)
            self.assertTrue(bot.service_progress()['telegram_poll']['ok'])
            self.enqueue()
            self.assertIsNotNone(bot.service_progress()['notification_queue']['oldest_pending_age_seconds'])


class UpdateTests(DatabaseCase):
    def updates(self):
        return [{'update_id': update_id, 'message': {'chat': {'id': 1, 'type': 'private'}, 'text': command}}
                for update_id, command in ((20, '/stop'), (21, '/start'))]

    def test_telegram_400_and_403_do_not_stop_processing_update_batch(self):
        updates = [
            {'update_id': update_id, 'message': {'chat': {'id': 1, 'type': 'private'}, 'text': command}}
            for update_id, command in ((10, '/privacy'), (11, '/start'), (12, '/privacy'), (13, '/start'))
        ]
        send_results = [
            bot.TelegramAPIError('sendMessage', 400, 'bad request'),
            None,
            bot.TelegramAPIError('sendMessage', 403, 'forbidden'),
            None,
        ]
        with patch.object(bot, 'telegram', return_value={'result': updates}), \
                patch.object(bot, 'send_message', side_effect=send_results) as send, \
                patch.object(bot, 'show_subscription_panel'):
            self.assertEqual(bot.handle_updates({}, 10), 14)
        self.assertEqual(send.call_count, 4)
        self.assertTrue(all(storage.is_update_processed(self.db, update_id) for update_id in range(10, 14)))

    def test_sqlite_lock_before_command_and_after_subscription_change(self):
        for operation in ('is_update_processed', 'mark_update_processed'):
            with self.subTest(operation=operation):
                storage.set_subscriptions(self.db, 1, {A})
                with storage._connection(self.db) as connection:
                    connection.execute('DELETE FROM processed_updates')
                original = getattr(storage, operation)
                calls = []
                def transient(database, update_id):
                    calls.append(update_id)
                    if len(calls) == 1:
                        raise sqlite3.OperationalError('database is locked')
                    return original(database, update_id)
                with patch.object(bot, 'telegram', return_value={'result': self.updates()}) as api, \
                        patch.object(storage, operation, side_effect=transient), \
                        patch.object(bot, 'send_message'), patch.object(bot, 'show_subscription_panel'), \
                        patch.object(bot.time, 'sleep') as sleep:
                    self.assertEqual(bot.handle_updates({}, 20), 22)
                    sleep.assert_called_once_with(1)
                    api.assert_called_once_with('getUpdates', {'offset': 20, 'timeout': 25}, timeout=30)
                self.assertEqual(calls, [20, 20, 21] if operation == 'is_update_processed' else [21, 21])
                self.assertEqual(storage.get_subscriptions(self.db, 1), set())
                self.assertTrue(storage.is_update_processed(self.db, 20))
                self.assertTrue(storage.is_update_processed(self.db, 21))
                with closing(sqlite3.connect(self.db)) as independent:
                    self.assertEqual(
                        independent.execute(
                            "SELECT COUNT(*) FROM processed_updates WHERE update_id = 20"
                        ).fetchone()[0], 1,
                    )
                    self.assertEqual(
                        independent.execute(
                            "SELECT COUNT(*) FROM subscriptions WHERE chat_id = '1'"
                        ).fetchone()[0], 0,
                    )

    def test_command_timeout_restart_and_replay_preserve_new_subscription(self):
        storage.set_subscriptions(self.db, 1, {A})
        update = {'update_id': 30, 'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/stop'}}
        with patch.object(bot, 'telegram', return_value={'ok': True, 'result': [update]}), \
                patch.object(bot, 'show_subscription_panel', side_effect=bot.TelegramAPIError(
                    'sendMessage', 500, 'timeout')), patch.object(bot.time, 'sleep'):
            self.assertEqual(bot.handle_updates({}, 30), 30)
        self.assertTrue(storage.is_update_processed(self.db, 30))
        storage.set_subscriptions(self.db, 1, {B})
        storage.initialize_database(self.db, self.root / 'state.json', [])
        with patch.object(bot, 'telegram', return_value={'ok': True, 'result': [update]}), \
                patch.object(bot, 'show_subscription_panel') as reply:
            self.assertEqual(bot.handle_updates({}, 30), 31)
            reply.assert_not_called()
        self.assertEqual(storage.get_subscriptions(self.db, 1), {B})

    def test_delete_me_timeout_restart_and_replay_preserve_recreated_profile(self):
        storage.set_subscriptions(self.db, 1, {A})
        update = {'update_id': 31, 'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/delete_me'}}
        with patch.object(bot, 'telegram', return_value={'ok': True, 'result': [update]}), \
                patch.object(bot, 'send_message', side_effect=bot.TelegramAPIError(
                    'sendMessage', 500, 'timeout')), patch.object(bot.time, 'sleep'):
            self.assertEqual(bot.handle_updates({}, 31), 31)
        with closing(sqlite3.connect(self.db)) as independent:
            self.assertEqual(independent.execute("SELECT COUNT(*) FROM users WHERE chat_id = '1'").fetchone()[0], 0)
            self.assertEqual(independent.execute(
                'SELECT COUNT(*) FROM processed_updates WHERE update_id = 31').fetchone()[0], 1)
        storage.set_subscriptions(self.db, 1, {B})
        storage.initialize_database(self.db, self.root / 'state.json', [])
        with patch.object(bot, 'telegram', return_value={'ok': True, 'result': [update]}), \
                patch.object(bot, 'send_message') as reply:
            self.assertEqual(bot.handle_updates({}, 31), 32)
            reply.assert_not_called()
        self.assertEqual(storage.get_subscriptions(self.db, 1), {B})

    def test_unsubscribe_update_rolls_back_data_and_marker_on_sqlite_failure(self):
        storage.set_subscriptions(self.db, 1, {A})
        with storage._connection(self.db) as connection:
            connection.execute("""CREATE TRIGGER fail_profile_delete BEFORE DELETE ON users
                WHEN OLD.chat_id = '1' BEGIN SELECT RAISE(ABORT, 'injected failure'); END""")
        update = {'update_id': 32, 'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/delete_me'}}
        following = {'update_id': 33, 'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/start'}}
        with patch.object(bot, 'telegram', return_value={'ok': True, 'result': [update, following]}), \
                patch.object(bot, 'send_message') as send, patch.object(bot, 'show_subscription_panel') as panel, \
                patch.object(bot.time, 'sleep'):
            self.assertEqual(bot.handle_updates({}, 32), 32)
            send.assert_not_called()
            panel.assert_not_called()
        with closing(sqlite3.connect(self.db)) as independent:
            self.assertEqual(independent.execute("SELECT COUNT(*) FROM users WHERE chat_id = '1'").fetchone()[0], 1)
            self.assertEqual(independent.execute("SELECT COUNT(*) FROM subscriptions WHERE chat_id = '1'").fetchone()[0], 1)
            self.assertEqual(independent.execute(
                'SELECT COUNT(*) FROM processed_updates WHERE update_id IN (32, 33)').fetchone()[0], 0)

    def test_p_none_timeout_replay_does_not_remove_recreated_subscription(self):
        storage.set_subscriptions(self.db, 1, {A})
        update = {'update_id': 34, 'callback_query': {'id': 'callback-34', 'from': {'id': 1}, 'data': 'p:none',
                  'message': {'message_id': 8, 'chat': {'id': 1, 'type': 'private'}}}}
        with patch.object(bot, 'telegram', side_effect=[{'ok': True, 'result': [update]},
                bot.TelegramTransportError('callback response interrupted')]), patch.object(bot.time, 'sleep'):
            self.assertEqual(bot.handle_updates({}, 34), 34)
        self.assertTrue(storage.is_update_processed(self.db, 34))
        storage.set_subscriptions(self.db, 1, {B})
        with patch.object(bot, 'telegram', return_value={'ok': True, 'result': [update]}), \
                patch.object(bot, 'edit_subscription_panel') as edit:
            self.assertEqual(bot.handle_updates({}, 34), 35)
            edit.assert_not_called()
        self.assertEqual(storage.get_subscriptions(self.db, 1), {B})

    def test_exhausted_lock_preserves_offset_and_later_updates_until_next_poll(self):
        updates = [{'update_id': 19}, *self.updates()]
        storage.mark_update_processed(self.db, 19)
        original = storage.is_update_processed

        def locked(database, update_id):
            if update_id == 20:
                raise sqlite3.OperationalError('database is locked')
            return original(database, update_id)

        with patch.object(bot, 'telegram', return_value={'result': updates}), \
                patch.object(storage, 'is_update_processed', side_effect=locked), \
                patch.object(bot, 'handle_update') as handle, patch.object(bot.time, 'sleep') as sleep:
            offset = bot.handle_updates({}, 19)
            self.assertEqual(offset, 20)
            handle.assert_not_called()
            self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2, 3])
        with patch.object(bot, 'telegram', return_value={'result': self.updates()}) as api, \
                patch.object(bot, 'send_message'), patch.object(bot, 'show_subscription_panel'):
            self.assertEqual(bot.handle_updates({}, offset), 22)
            self.assertEqual(api.call_args.args[1]['offset'], 20)

    def test_non_retryable_sqlite_error_preserves_offset_and_diagnostic(self):
        with patch.object(bot, 'telegram', return_value={'result': self.updates()}), \
                patch.object(storage, 'is_update_processed', side_effect=sqlite3.OperationalError('no such table: processed_updates')), \
                patch.object(bot.time, 'sleep'), patch('builtins.print') as output:
            self.assertEqual(bot.handle_updates({}, 20), 20)
            self.assertIn('no such table', bot.STORAGE_HEALTH['last_error'])
            self.assertIn('требующая проверки', output.call_args.args[0])


class TelegramTransportTests(DatabaseCase):
    class Response:
        def __init__(self, value):
            self.value = value

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def read(self):
            if isinstance(self.value, BaseException):
                raise self.value
            return self.value

    def test_incomplete_poll_response_keeps_offset_and_next_response_is_processed(self):
        update = {'update_id': 40}
        with patch.object(bot.urllib.request, 'urlopen', side_effect=[
                self.Response(http.client.IncompleteRead(b'{"ok":', 20)),
                self.Response(b'{"ok":true,"result":[{"update_id":40}]}')]), \
                patch.object(bot.time, 'sleep'):
            with self.assertRaises(bot.TelegramTransportError):
                bot.handle_updates({}, 40)
            self.assertEqual(bot.handle_updates({}, 40), 41)
        self.assertTrue(storage.is_update_processed(self.db, update['update_id']))

    def test_malformed_json_and_unexpected_getupdates_shape_are_transport_errors(self):
        for body in (b'{broken', b'{"ok":true}', b'{"ok":true,"result":{}}'):
            with self.subTest(body=body), patch.object(bot.urllib.request, 'urlopen',
                    return_value=self.Response(body)):
                with self.assertRaises(bot.TelegramTransportError):
                    bot.telegram('getUpdates')

    def test_http_authorization_rate_limit_and_server_errors_are_preserved(self):
        for status in (401, 403, 429, 500):
            body = json.dumps({
                'ok': False,
                'error_code': status,
                'description': 'fixture error',
                'parameters': {'retry_after': 17} if status == 429 else {},
            }).encode()
            error = urllib.error.HTTPError(
                'https://api.telegram.org/botTEST_TOKEN/sendMessage',
                status,
                'fixture error',
                {'Retry-After': '60'} if status == 429 else {},
                io.BytesIO(body),
            )
            with self.subTest(status=status), patch.object(bot.urllib.request, 'urlopen', side_effect=error):
                with self.assertRaises(bot.TelegramAPIError) as raised:
                    bot.telegram('sendMessage')
                self.assertEqual(raised.exception.error_code, status)
                self.assertNotIn('TEST_TOKEN', str(raised.exception))
                self.assertEqual(raised.exception.retry_after, 17 if status == 429 else None)

    def test_incomplete_delivery_response_is_retried_then_sent(self):
        self.enqueue()
        good_response = self.Response(b'{"ok":true,"result":{}}')
        with patch.object(bot.urllib.request, 'urlopen', side_effect=[
                self.Response(http.client.IncompleteRead(b'{"ok":', 20)), good_response]) as request:
            self.assertTrue(bot.deliver_one_notification())
            self.assertEqual(self.rows()[0]['state'], 'pending')
            now = time.time()
            with patch.object(bot.time, 'time', return_value=now + 10):
                self.assertTrue(bot.deliver_one_notification())
            request.assert_called()
        self.assertEqual(self.rows()[0]['state'], 'sent')


class NotificationQueryPlanTests(DatabaseCase):
    def test_stale_status_lookup_uses_expression_index(self):
        with storage._connection(self.db) as connection:
            plan = connection.execute(
                'EXPLAIN QUERY PLAN ' + storage.OUTDATED_NOTIFICATION_CANCELLATION_SQL,
                (datetime.now(timezone.utc).isoformat(), time.time()),
            ).fetchall()
        details = [row['detail'] for row in plan]
        self.assertTrue(any('SEARCH statuses USING INDEX statuses_by_status_key' in detail
                            for detail in details), details)
        self.assertFalse(any('SCAN statuses' in detail for detail in details), details)


class SnapshotTests(DatabaseCase):
    def test_same_legacy_snapshot_preserves_source_slots_in_public_status_and_command(self):
        start = datetime(2099, 1, 1, 14, tzinfo=bot.MOSCOW).timestamp()
        snapshot = {'state': 'available', 'slots': [SLOT, {**SLOT, 'time': '14:01'}],
                    'checked_epoch': start - 60}
        storage.save_statuses(self.db, {KEY: snapshot})
        expected_times = ['14:00', '14:01']
        for now in (start - 1, start, start + 60):
            with self.subTest(now=now), patch.object(bot.time, 'time', return_value=now):
                view = bot.web_all_status_payload()['cities'][0]['excursions'][0]['availability']['group']
                self.assertEqual([slot['time'] for slot in view['slots']], expected_times)
                self.assertEqual(view['stale'], not bool(expected_times))
                self.assertEqual([slot['time'] for slot in view['last_availability']['slots']], expected_times)
                with patch.object(bot, 'send_rich_message') as send:
                    bot.handle_update({}, {'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/status'}})
                text = send.call_args.args[1]
                self.assertEqual('Есть места' in text, bool(expected_times))
                for session_time in ('14:00', '14:01'):
                    self.assertEqual(session_time in text, session_time in expected_times)
        self.assertEqual(storage.get_statuses(self.db)[KEY], snapshot)


class MigrationTests(unittest.TestCase):
    def test_backup_check_and_restore_commands_on_test_copy(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database, backup, restored = root / 'b.sqlite3', root / 'backup.sqlite3', root / 'restored.sqlite3'
            storage.initialize_database(database, root / 'state.json', [])
            storage.set_subscriptions(database, 1, {A})
            command = [sys.executable, str(Path(storage.__file__))]
            for arguments in (['backup', str(database), str(backup)], ['check', str(backup)],
                              ['restore', str(backup), str(restored), '--offline']):
                result = subprocess.run(command + arguments, capture_output=True, timeout=5)
                self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(storage.get_subscriptions(restored, 1), {A})
            result = subprocess.run(command + ['restore', str(backup), str(restored)], capture_output=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)

    def test_old_versions_preserve_data_and_are_repeatable(self):
        # Independent historical DDL, including the incorrectly labelled v1/v3 layout.
        for version in (1, 2, 3):
            with self.subTest(version=version), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                database = root / 'old.sqlite3'
                now = datetime.now(timezone.utc).isoformat()
                with closing(sqlite3.connect(database)) as connection, connection:
                    connection.executescript('''
                        CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                        CREATE TABLE users(chat_id TEXT PRIMARY KEY, created_at TEXT NOT NULL,
                            updated_at TEXT NOT NULL, monitoring_error_notifications INTEGER NOT NULL DEFAULT 0,
                            settings_revision INTEGER NOT NULL DEFAULT 1);
                        CREATE TABLE subscriptions(chat_id TEXT NOT NULL REFERENCES users(chat_id),
                            excursion_key TEXT NOT NULL, mode TEXT NOT NULL, created_at TEXT NOT NULL,
                            PRIMARY KEY(chat_id, excursion_key, mode));
                        CREATE TABLE statuses(excursion_key TEXT NOT NULL, mode TEXT NOT NULL,
                            payload_json TEXT NOT NULL, checked_at TEXT NOT NULL DEFAULT '',
                            PRIMARY KEY(excursion_key, mode));
                        CREATE TABLE notification_outbox(id INTEGER PRIMARY KEY AUTOINCREMENT,
                            event_id TEXT NOT NULL, chat_id TEXT NOT NULL, payload_json TEXT NOT NULL,
                            state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','processing','sent')),
                            attempts INTEGER NOT NULL DEFAULT 0, available_at REAL NOT NULL DEFAULT 0,
                            lease_until REAL NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '',
                            created_at TEXT NOT NULL, sent_at TEXT NOT NULL DEFAULT '',
                            status_key TEXT NOT NULL DEFAULT '', status_checked_at TEXT NOT NULL DEFAULT '',
                            UNIQUE(event_id, chat_id));
                        CREATE TABLE processed_updates(update_id INTEGER PRIMARY KEY, processed_at TEXT NOT NULL);
                    ''')
                    connection.executemany('INSERT INTO metadata VALUES (?, ?)', [('schema_version', str(version)), ('legacy_state_imported', '1')])
                    connection.execute("INSERT INTO users VALUES ('1', ?, ?, 0, 7)", (now, now))
                    connection.execute("INSERT INTO subscriptions VALUES ('1', 'catalog:test:a', 'group', ?)", (now,))
                    connection.execute("INSERT INTO statuses VALUES (?, 'group', ?, ?)", (KEY.rsplit('|', 1)[0], json.dumps({'state': 'available', 'slots': [SLOT]}), now))
                    message = json.dumps({'method': 'sendMessage', 'chat_id': '1', 'message': 'legacy'})
                    for event, state, sent, checked in [('compatible', 'pending', '', now), ('ambiguous', 'pending', '', ''), ('false-sent', 'sent', '', now), ('delivered', 'sent', now, now)]:
                        connection.execute('INSERT INTO notification_outbox(event_id,chat_id,payload_json,state,created_at,sent_at,status_key,status_checked_at) VALUES (?,?,?,?,?,?,?,?)', (event, '1', message, state, now, sent, KEY, checked))
                for _ in range(2):
                    storage.initialize_database(database, root / 'state.json', [], {KEY: {A}})
                self.assertEqual(storage.get_user_settings(database, 1), ({A}, '7', ''))
                with closing(sqlite3.connect(database)) as connection, connection:
                    self.assertEqual(
                        connection.execute("SELECT value FROM metadata WHERE key='schema_version'").fetchone()[0],
                        storage.SCHEMA_VERSION,
                    )
                    self.assertEqual(connection.execute('SELECT event_id,state FROM notification_outbox ORDER BY id').fetchall(), [('compatible', 'pending'), ('ambiguous', 'cancelled'), ('false-sent', 'cancelled'), ('delivered', 'sent')])
                self.assertIsNotNone(storage.claim_notification(database, time.time()))

    def test_minimal_v1_and_legacy_import(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database, state = root / 'b.sqlite3', root / 'state.json'
            with closing(sqlite3.connect(database)) as connection, connection:
                connection.executescript("""
                    CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                    INSERT INTO metadata VALUES('schema_version','1');
                    CREATE TABLE users(chat_id TEXT PRIMARY KEY,created_at TEXT NOT NULL,updated_at TEXT NOT NULL);
                    CREATE TABLE subscriptions(chat_id TEXT, excursion_key TEXT,mode TEXT,created_at TEXT,PRIMARY KEY(chat_id,excursion_key,mode));
                    CREATE TABLE statuses(excursion_key TEXT,mode TEXT,payload_json TEXT,checked_at TEXT,PRIMARY KEY(excursion_key,mode));
                """)
            state.write_text(json.dumps({'subscribers': {'1': [A]}, 'statuses': {KEY: {'state': 'none'}}}))
            migrated = storage.initialize_database(database, state, [])
            self.assertEqual(migrated['subscriptions'], 1)
            self.assertTrue(Path(migrated['backup_path']).is_file())
            self.assertFalse(state.exists())
            self.assertIsNone(storage.initialize_database(database, state, []))
            self.assertEqual(storage.get_subscriptions(database, 1), {A})
            self.assertIn(KEY, storage.get_statuses(database))

    def test_corrupt_json_and_future_schema_fail_explicitly(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = root / 'state.json'
            state.write_text('{broken')
            with self.assertRaises(RuntimeError):
                storage.initialize_database(root / 'b.sqlite3', state, [])
            self.assertTrue(state.exists())
            with closing(sqlite3.connect(root / 'future.sqlite3')) as connection, connection:
                connection.executescript("CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT); INSERT INTO metadata VALUES('schema_version','99');")
            with self.assertRaises(RuntimeError):
                storage.initialize_database(root / 'future.sqlite3', root / 'missing', [])


class ParsingTests(unittest.TestCase):
    def schedule(self, timestamp, session_time='14:00'):
        return [{'weeks': [{'days': [{'times': [{'dateTS': timestamp, 'time': session_time, 'seats': 3}]}]}]}]

    def test_boolean_schedule_dates_are_unknown(self):
        for timestamp in (True, False):
            with self.subTest(timestamp=timestamp):
                state, slots, detail = bot.parse_schedule(self.schedule(timestamp))
                self.assertEqual(state, 'unknown')
                self.assertEqual(slots, [])
                self.assertIn('дата', detail.lower())

    def test_source_time_is_preserved_invalid_time_and_dedup(self):
        past = datetime(2020, 1, 1, tzinfo=bot.MOSCOW).timestamp()
        future = datetime(2099, 1, 1, tzinfo=bot.MOSCOW).timestamp()
        state, slots, _ = bot.parse_schedule(self.schedule(past))
        self.assertEqual(state, 'available')
        self.assertEqual(slots, [{'date': '01.01.2020', 'time': '14:00', 'seats': 3}])
        self.assertEqual(bot.parse_schedule(self.schedule(future, '99:99'))[0], 'unknown')
        schedule = self.schedule(future)
        schedule[0]['weeks'][0]['days'][0]['times'] *= 2
        self.assertEqual(len(bot.parse_schedule(schedule)[1]), 1)
        schedule[0]['disabledAll'] = True
        self.assertEqual(bot.parse_schedule(schedule)[0], 'none')

    def test_saved_moscow_date_timestamp_contract(self):
        fixture = json.loads((Path(__file__).parent.parent / 'docs/fixtures/reservation-schedule-disabled.json').read_text(encoding='utf-8'))
        date = datetime.fromtimestamp(fixture['time']['dateTS'], bot.MOSCOW)
        self.assertEqual((date.day, date.hour), (8, 0))
        self.assertEqual(fixture['time']['time'], '14:00')

    def test_fake_museum_http_response_and_retry_after(self):
        schedule = self.schedule(datetime(2099, 1, 1, tzinfo=bot.MOSCOW).timestamp())
        response = io.BytesIO(('<reservation-form :schedule="' + html.escape(json.dumps(schedule), quote=True) + '"></reservation-form>').encode())
        from email.message import Message
        response.headers = Message()
        with patch.object(urllib.request, 'urlopen', return_value=response):
            self.assertEqual(bot.fetch_page((('test', 'group'), URL))[1]['state'], 'available')
        error = urllib.error.HTTPError(URL, 429, 'pause', {'Retry-After': '60'}, None)
        with patch.object(urllib.request, 'urlopen', side_effect=error):
            self.assertEqual(bot.fetch_page((('test', 'group'), URL))[1]['retry_after'], 60)
        from email.utils import formatdate
        error = urllib.error.HTTPError(URL, 503, 'pause', {'Retry-After': formatdate(time.time() + 120, usegmt=True)}, None)
        with patch.object(urllib.request, 'urlopen', side_effect=error):
            delay = bot.fetch_page((('test', 'group'), URL))[1]['retry_after']
            self.assertGreater(delay, 118)
            self.assertLessEqual(delay, 120)
        error = urllib.error.HTTPError(URL, 503, 'pause', {'Retry-After': 'Infinity'}, None)
        with patch.object(urllib.request, 'urlopen', side_effect=error):
            self.assertEqual(bot.fetch_page((('test', 'group'), URL))[1]['retry_after'], 0)

    def test_catalog_validation_and_diff(self):
        with self.assertRaises(ValueError):
            catalog.validate_catalog({'cities': []})
        updated = copy.deepcopy(CATALOG)
        updated['cities'][0]['excursions'][0]['name'] = 'Изменено'
        updated['cities'][0]['excursions'].pop()
        updated['cities'][0]['excursions'].append({'id': 'c', 'name': 'Третья', 'reservation_urls': {}})
        report = catalog.catalog_diff(CATALOG, updated)
        self.assertEqual(list(report['added']), ['test:c'])
        self.assertEqual(list(report['removed']), ['test:b'])
        self.assertEqual(list(report['changed']), ['test:a'])

    def test_catalog_candidate_command_is_offline_and_preserves_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            current, candidate, report = root / 'catalog.json', root / 'candidate.json', root / 'diff.json'
            original = json.dumps(CATALOG, ensure_ascii=False)
            current.write_text(original, encoding='utf-8')
            result = subprocess.run([sys.executable, str(Path(catalog.__file__)), '--input', str(current),
                                     '--compare', str(current), '--output', str(candidate), '--report', str(report)],
                                    capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(current.read_text(encoding='utf-8'), original)
            self.assertEqual(json.loads(report.read_text()), {
                'active_route_count': {'before': 1, 'after': 1},
                'added': {}, 'removed': {}, 'changed': {}, 'cities': {},
            })
            self.assertTrue(candidate.is_file())

    def test_report_collisions_preserve_every_catalog_file(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            root = Path(directory)
            current, candidate, output = (root / name for name in ('catalog.json', 'input.json', 'output.json'))
            files = [current, candidate, output]
            for index, file in enumerate(files):
                file.write_text(json.dumps({**CATALOG, 'marker': index}), encoding='utf-8')
            originals = {file: file.read_bytes() for file in files}
            for target in files:
                aliases = [target, target.parent / '.' / target.name, Path(os.path.relpath(target))]
                hardlink = root / ('hardlink-' + target.name)
                try:
                    hardlink.hardlink_to(target)
                    aliases.append(hardlink)
                except OSError:
                    pass
                symlink = root / ('symlink-' + target.name)
                try:
                    symlink.symlink_to(target)
                    aliases.append(symlink)
                except OSError:
                    pass
                for alias in aliases:
                    with self.subTest(target=target.name, report=alias), \
                            patch.object(sys, 'argv', ['catalog.py', '--input', str(candidate), '--compare', str(current),
                                                       '--output', str(output), '--report', str(alias)]), \
                            patch.object(catalog, 'fetch_catalog') as fetch:
                        with self.assertRaisesRegex(ValueError, 'отдельный файл'):
                            catalog.main()
                        fetch.assert_not_called()
                        for file, original in originals.items():
                            self.assertEqual(file.read_bytes(), original)

    def test_default_candidate_input_is_validated_without_rewriting(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            candidate, report = root / 'catalog.candidate.json', root / 'report.json'
            candidate.write_text(json.dumps(CATALOG) + '  \n', encoding='utf-8')
            original = candidate.read_bytes()
            with patch.object(sys, 'argv', ['catalog.py', '--input', str(candidate), '--output', str(candidate),
                                           '--report', str(report)]), patch.object(catalog, 'write_catalog') as write:
                catalog.main()
                write.assert_not_called()
            self.assertEqual(candidate.read_bytes(), original)
            self.assertIn('added', json.loads(report.read_text(encoding='utf-8')))
            # The documented relative default --input catalog.candidate.json follows the same path.
            working_directory = os.getcwd()
            try:
                os.chdir(root)
                (root / 'catalog.json').write_text(json.dumps(CATALOG), encoding='utf-8')
                with patch.object(catalog, '__file__', str(root / 'catalog.py')), \
                        patch.object(sys, 'argv', ['catalog.py', '--input', 'catalog.candidate.json']), \
                        patch.object(catalog, 'write_catalog') as write:
                    catalog.main()
                    write.assert_not_called()
            finally:
                os.chdir(working_directory)
            self.assertEqual(candidate.read_bytes(), original)

    def test_atomic_report_failure_preserves_previous_report(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / 'report.json'
            report.write_bytes(b'old report')
            with patch.object(Path, 'replace', side_effect=OSError('replace failed')):
                with self.assertRaisesRegex(OSError, 'replace failed'):
                    catalog.write_json_atomic(report, {'added': {}})
            self.assertEqual(report.read_bytes(), b'old report')
            self.assertEqual(list(Path(directory).glob('*.tmp')), [])


class ManualCheckTests(DatabaseCase):
    def run_queued_checks(self, result):
        items = [bot.SITE_ROUTE_QUEUE.get_nowait() for _ in range(bot.SITE_ROUTE_QUEUE.qsize())]
        with patch.object(bot.SITE_ROUTE_QUEUE, 'get', side_effect=items + [RuntimeError('end of fixture')]), patch.object(bot, 'fetch_page', return_value=(('', 'group'), result)) as fetch:
            with self.assertRaisesRegex(RuntimeError, 'end of fixture'):
                bot._site_queue_worker()
        self.assertEqual(bot.SITE_ROUTE_QUEUE.unfinished_tasks, 0)
        return fetch.call_count

    def test_request_rechecks_recent_status_and_does_not_duplicate_notifications(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        before = self.rows()
        bot.schedule_due_routes([self.route], self.state, False, set())
        self.assertTrue(bot.SITE_ROUTE_QUEUE.empty())
        bot.SITE_CHECK_REQUESTED.set()
        with patch.object(bot, '_start_site_queue_workers'), patch.object(bot, 'is_watch_time', return_value=False), patch.object(bot.SITE_CHECK_REQUESTED, 'wait', side_effect=RuntimeError('end of fixture')):
            with self.assertRaisesRegex(RuntimeError, 'end of fixture'):
                bot.site_availability_loop(self.state)
        self.assertFalse(bot.SITE_CHECK_REQUESTED.is_set())
        self.assertEqual(bot.SITE_ROUTE_QUEUE.qsize(), 1)
        self.assertEqual(self.run_queued_checks({'state': 'available', 'slots': [SLOT]}), 1)
        self.assertEqual(self.rows(), before)
        self.assertEqual(storage.get_statuses(self.db)[KEY]['state'], 'available')
        bot.schedule_due_routes([self.route], self.state, False, set())
        self.assertTrue(bot.SITE_ROUTE_QUEUE.empty())

    def test_request_upgrades_pending_route_and_coalesces_repeated_requests(self):
        bot.schedule_due_routes([self.route], self.state, False, set())
        bot.SITE_LAST_CHECKED[URL] = time.monotonic()
        for _ in range(2):
            bot._schedule_site_routes(bot.catalog_booking_routes(), self.state, 0, 900, -1)
        self.assertEqual(bot.SITE_ROUTE_QUEUE.qsize(), 1)
        self.assertEqual(self.run_queued_checks({'state': 'available', 'slots': [SLOT]}), 1)
        self.assertEqual(len(self.rows()), 1)
        self.assertFalse(bot.SITE_SCHEDULED)

    def test_request_preserves_active_checks_and_retry_pause(self):
        bot.SITE_IN_PROGRESS.add(URL)
        bot._schedule_site_routes([self.route], self.state, 0, 900, -1)
        self.assertTrue(bot.SITE_ROUTE_QUEUE.empty())
        bot.SITE_IN_PROGRESS.clear()
        bot.SITE_RETRY_AFTER[URL] = time.monotonic() + 60
        bot._schedule_site_routes([self.route], self.state, 0, 900, -1)
        self.assertTrue(bot.SITE_ROUTE_QUEUE.empty())


class HTTPTests(DatabaseCase):
    def setUp(self):
        super().setUp()
        self.server = bot.BoundedHTTPServer(('127.0.0.1', 0), bot.StatusRequestHandler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.base = f'http://127.0.0.1:{self.server.server_port}'

    def test_manual_check_accepts_local_request_only_when_scheduler_ready(self):
        with patch.object(bot, 'DATABASE_READY', True), patch.dict(bot.SCHEDULER, state='running'):
            for _ in range(2):
                with urllib.request.urlopen(urllib.request.Request(self.base + '/internal/check', data=b'')) as response:
                    self.assertEqual(response.status, 202)
                    self.assertTrue(json.load(response)['ok'])
            self.assertTrue(bot.SITE_CHECK_REQUESTED.is_set())
        bot.SITE_CHECK_REQUESTED.clear()
        with patch.object(bot, 'DATABASE_READY', False):
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(urllib.request.Request(self.base + '/internal/check', data=b''))
            self.assertEqual(caught.exception.code, 503)
            caught.exception.close()
        self.assertFalse(bot.SITE_CHECK_REQUESTED.is_set())

    def test_manual_check_rejects_non_loopback_peer(self):
        handler = object.__new__(bot.StatusRequestHandler)
        handler.path = '/internal/check'
        handler.client_address = ('172.18.0.3', 12345)
        with patch.object(handler, '_send_json') as send:
            handler.do_POST()
        self.assertEqual(send.call_args.args[0], 403)
        self.assertFalse(bot.SITE_CHECK_REQUESTED.is_set())

    def test_readiness_details_reject_non_loopback_peer(self):
        handler = object.__new__(bot.StatusRequestHandler)
        handler.path = '/readyz'
        handler.client_address = ('172.18.0.3', 12345)
        with patch.object(handler, 'send_error') as send:
            handler._do_GET()
        send.assert_called_once_with(404)
        self.assertTrue(bot.is_loopback_address('127.0.0.1'))
        self.assertTrue(bot.is_loopback_address('::1'))
        self.assertFalse(bot.is_loopback_address('172.18.0.3'))

    def test_privacy_page_is_served_publicly(self):
        with urllib.request.urlopen(self.base + '/privacy') as response:
            self.assertEqual(response.status, 200)
            page = response.read().decode('utf-8')
        self.assertIn('<title>Данные и конфиденциальность · Мониторинг экскурсий</title>', page)
        self.assertIn('/delete_me', page)
        self.assertIn('mailto:privacy@muzey-cbr.ru', page)

    def test_public_site_metadata_assets(self):
        for path, content_type in (
            ('/robots.txt', 'text/plain'),
            ('/sitemap.xml', 'application/xml'),
            ('/social-preview.png', 'image/png'),
            ('/favicon.svg', 'image/svg+xml'),
            ('/favicon.ico', 'image/x-icon'),
            ('/icon-32.png', 'image/png'),
            ('/icon-48.png', 'image/png'),
            ('/icon-192.png', 'image/png'),
            ('/icon-512.png', 'image/png'),
            ('/apple-touch-icon.png', 'image/png'),
            ('/site.webmanifest', 'application/manifest+json'),
        ):
            with self.subTest(path=path), urllib.request.urlopen(self.base + path) as response:
                self.assertEqual(response.status, 200)
                self.assertTrue(response.headers['Content-Type'].startswith(content_type))
                self.assertTrue(response.read())

    def test_sqlite_errors_are_503(self):
        with patch.object(storage, 'get_statuses', side_effect=sqlite3.OperationalError('database locked')):
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(self.base + '/api/status?all=1')
            self.assertEqual(caught.exception.code, 503)
            self.assertIn('Хранилище', json.loads(caught.exception.read())['error'])
            caught.exception.close()
        with patch.object(bot, 'process_miniapp_request', side_effect=sqlite3.OperationalError('locked')):
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(urllib.request.Request(self.base + '/api/miniapp/settings', data=b'{}'))
            self.assertEqual(caught.exception.code, 503)
            caught.exception.close()

    def test_removed_subscription_in_stale_miniapp_save_returns_409(self):
        storage.set_subscriptions(self.db, 1, {A}, status_layout='table')
        with patch.object(bot, 'authenticate_miniapp_init_data', return_value='1'):
            initial = bot.process_miniapp_request({'action': 'load'})
        storage.set_subscriptions(self.db, 1, set(), status_layout='vertical')
        updated_catalog = copy.deepcopy(bot.CATALOG)
        updated_catalog['cities'][0]['suspended'] = True
        bot.CATALOG = updated_catalog

        def post(data):
            request = urllib.request.Request(
                self.base + '/api/miniapp/settings',
                data=json.dumps({'init_data': 'test', **data}).encode('utf-8'),
                headers={'Content-Type': 'application/json'},
            )
            return urllib.request.urlopen(request)

        with patch.object(bot, 'authenticate_miniapp_init_data', return_value='1'):
            with self.assertRaises(urllib.error.HTTPError) as caught:
                post({
                    'action': 'save', 'subscriptions': [A], 'status_layout': 'table',
                    'settings_version': initial['settings_version'],
                })
            self.assertEqual(caught.exception.code, 409)
            self.assertFalse(json.load(caught.exception)['ok'])
            caught.exception.close()
            with post({'action': 'load'}) as response:
                current = json.load(response)
            self.assertEqual(current['subscriptions'], [])
            self.assertEqual(current['status_layout'], 'vertical')
            with post({
                'action': 'save', 'subscriptions': [], 'status_layout': 'table',
                'settings_version': current['settings_version'],
            }) as response:
                saved = json.load(response)
        self.assertEqual(saved['status_layout'], 'table')
        self.assertEqual(storage.get_subscriptions(self.db, 1), set())

    def test_late_5xx_after_miniapp_unsubscribe_keeps_notification_cancelled(self):
        self.scan({'state': 'available', 'slots': [SLOT]})
        with patch.object(bot, 'authenticate_miniapp_init_data', return_value='1'):
            initial = bot.process_miniapp_request({'action': 'load', 'init_data': 'test'})

        def unsubscribe_then_503(chat_id, message):
            payload = {
                'action': 'save', 'init_data': 'test', 'subscriptions': [], 'status_layout': 'table',
                'settings_version': initial['settings_version'],
            }
            request = urllib.request.Request(
                self.base + '/api/miniapp/settings',
                data=json.dumps(payload).encode('utf-8'),
                headers={'Content-Type': 'application/json'},
            )
            with patch.object(bot, 'authenticate_miniapp_init_data', return_value='1'):
                with urllib.request.urlopen(request) as response:
                    saved = json.load(response)
            self.assertTrue(saved['ok'])
            raise bot.TelegramAPIError('sendRichMessage', 503, 'temporary failure')

        with patch.object(bot, 'send_rich_message', side_effect=unsubscribe_then_503):
            self.assertTrue(bot.deliver_one_notification())

        self.assertEqual(self.rows()[0]['state'], 'cancelled')
        self.assertTrue(self.rows()[0]['finished_at'])
        self.assertEqual(storage.get_subscriptions(self.db, 1), set())

    def test_bounded_processing_and_read_timeout(self):
        for _ in range(32):
            self.server.slots.acquire()
        try:
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(self.base + '/healthz')
            self.assertEqual(caught.exception.code, 503)
            caught.exception.close()
        finally:
            for _ in range(32):
                self.server.slots.release()
        with patch.object(bot.StatusRequestHandler, 'read_timeout', 0.1):
            with socket.create_connection(('127.0.0.1', self.server.server_port)) as connection:
                connection.sendall(b'POST /api/miniapp/settings HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\n{')
                connection.settimeout(2)
                self.assertIn(b'408', connection.recv(4096))


@unittest.skipUnless(Path('/bin/bash').exists(), 'Deploy checks require bash')
class DeployTests(unittest.TestCase):
    def test_manual_check_command_and_menu(self):
        import shutil
        server = bot.BoundedHTTPServer(('127.0.0.1', 0), bot.StatusRequestHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'deploy').mkdir()
            shutil.copyfile(Path(__file__).parent.parent / 'deploy/manage.sh', root / 'deploy/manage.sh')
            (root / '.env').write_text('TELEGRAM_BOT_TOKEN=offline-test\n')
            stub = root / 'docker'
            stub.write_text('''#!/bin/bash
if [[ "$1 $2" == "compose version" ]]; then exit 0; fi
if [[ "$1 $2 $3 $4 $5" == "compose exec -T bot python" ]]; then shift 5; exec "$FAKE_PYTHON" "$@"; fi
exit 2
''')
            stub.chmod(0o755)
            env = {**os.environ, 'PATH': str(root) + os.pathsep + os.environ['PATH'],
                   'STATUS_WEB_PORT': str(server.server_port), 'PYTHONIOENCODING': 'utf-8',
                   'FAKE_PYTHON': sys.executable}
            script = ['/bin/bash', str(root / 'deploy/manage.sh')]
            with patch.object(bot, 'DATABASE_READY', True), patch.dict(bot.SCHEDULER, state='running'), patch.object(bot, 'SITE_CHECK_REQUESTED', threading.Event()):
                run = subprocess.run(script + ['check'], env=env, capture_output=True, timeout=10)
                self.assertEqual(run.returncode, 0, run.stderr)
                self.assertIn('Внеочередная проверка', run.stdout.decode('utf-8'))
                self.assertTrue(bot.SITE_CHECK_REQUESTED.is_set())
                bot.SITE_CHECK_REQUESTED.clear()
                run = subprocess.run(script + ['menu'], input=b'8\n0\n', env=env, capture_output=True, timeout=10)
                self.assertEqual(run.returncode, 0, run.stderr)
                self.assertTrue(bot.SITE_CHECK_REQUESTED.is_set())
                bot.SITE_CHECK_REQUESTED.clear()
                with patch.object(bot, 'DATABASE_READY', False):
                    run = subprocess.run(script + ['check'], env=env, capture_output=True, timeout=10)
                self.assertNotEqual(run.returncode, 0)
                self.assertIn(b'HTTP 503', run.stderr)
                self.assertFalse(bot.SITE_CHECK_REQUESTED.is_set())

    def test_wait_success_and_failure_diagnostics(self):
        import os
        import shutil
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'deploy').mkdir()
            shutil.copyfile(Path(__file__).parent.parent / 'deploy/manage.sh', root / 'deploy/manage.sh')
            (root / '.env').write_text('TELEGRAM_BOT_TOKEN=offline-test\n')
            stub = root / 'docker'
            stub.write_text('''#!/bin/bash
echo "$*" >> "$FAKE_DOCKER_LOG"
if [[ "$*" == *"compose up"* && "$FAKE_DOCKER_FAIL" == "1" ]]; then exit 1; fi
if [[ "$*" == *"compose ps -q"* ]]; then echo fake-container; fi
if [[ "$*" == *"compose logs"* ]]; then echo fixture-diagnostics; fi
if [[ "$*" == *"inspect"* ]]; then echo fixture-health; fi
exit 0
''')
            stub.chmod(0o755)
            log = root / 'commands.log'
            env = {**os.environ, 'PATH': str(root) + os.pathsep + os.environ['PATH'],
                   'FAKE_DOCKER_LOG': str(log), 'FAKE_DOCKER_FAIL': '0', 'DEPLOY_WAIT_SECONDS': '12'}
            run = subprocess.run(['/bin/bash', str(root / 'deploy/manage.sh'), 'start'], env=env, capture_output=True, timeout=5)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertIn('--wait --wait-timeout 12', log.read_text())
            env['FAKE_DOCKER_FAIL'] = '1'
            run = subprocess.run(['/bin/bash', str(root / 'deploy/manage.sh'), 'start'], env=env, capture_output=True, timeout=5)
            self.assertEqual(run.returncode, 1)
            self.assertIn(b'fixture-diagnostics', run.stderr)
            self.assertIn(b'fixture-health', run.stderr)


class WelcomeMessageTests(DatabaseCase):
    def test_start_sends_links_and_keeps_settings_panel(self):
        with patch.object(bot, 'STATUS_WEB_URL', 'https://example.org/?a=1&b=2'), \
                patch.object(bot, 'TELEGRAM_ADMIN_CHANNEL_ID', '-100123'), \
                patch.object(bot, 'send_message') as send, \
                patch.object(bot, 'show_subscription_panel') as panel:
            bot.handle_update({}, {'message': {'chat': {'id': 1, 'type': 'private'}, 'text': '/start'}})

        message = send.call_args.args[1]
        self.assertIn('href="https://t.me/ExcursionsCBR"', message)
        self.assertIn('href="https://example.org/?a=1&amp;b=2"', message)
        self.assertNotIn('-100123', message)
        self.assertEqual(send.call_args.kwargs['parse_mode'], 'HTML')
        self.assertEqual(send.call_args.kwargs['reply_markup'], bot.command_keyboard(1))
        panel.assert_called_once_with(1, {A, B})

    def test_welcome_uses_public_site_when_web_url_is_unset(self):
        with patch.object(bot, 'STATUS_WEB_URL', ''):
            self.assertIn('href="https://muzey-cbr.ru/"', bot.welcome_message())


if __name__ == '__main__':
    unittest.main()
