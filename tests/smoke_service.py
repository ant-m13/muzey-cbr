"""Start the real service with deterministic external responses and no external network.

Run inside the built image with --network none and an empty /data (tmpfs).
"""

import html
import io
import json
import sys
import threading
import time
import urllib.request
from datetime import datetime
from email.message import Message
from pathlib import Path

sys.path.insert(0, '/app')
import bot
import storage

URL = 'https://museum.cbr.ru/excursions/fixture/reservation-group/'
bot.TOKEN = 'offline-test-token'
bot.ADMIN_IDS = set()
bot.CATALOG = {'updated_at': '2026-12-09T00:00:00Z', 'cities': [
    {'code': 'fixture', 'name': 'Тестовый город', 'excursion_count': 1, 'excursions': [
        {'id': 'fixture', 'name': 'Тестовая экскурсия', 'reservation_urls': {'group': URL}},
    ]},
]}
schedule = [{'weeks': [{'days': [{'times': [{'dateTS': datetime(2099, 1, 1, tzinfo=bot.MOSCOW).timestamp(),
                                          'time': '14:00', 'seats': 3}]}]}]}]
museum_body = ('<reservation-form :schedule="' + html.escape(json.dumps(schedule), quote=True) + '"></reservation-form>').encode()
original_urlopen = urllib.request.urlopen
calls = []


def fake_urlopen(request, *args, **kwargs):
    url = request.full_url if isinstance(request, urllib.request.Request) else str(request)
    if url.startswith('http://127.0.0.1:'):
        return original_urlopen(request, *args, **kwargs)
    if url == URL:
        body = museum_body
        calls.append('museum')
    elif url.startswith('https://api.telegram.org/botoffline-test-token/'):
        method = url.rsplit('/', 1)[1]
        calls.append(method)
        if method == 'getUpdates':
            time.sleep(0.05)
        body = json.dumps({'ok': True, 'result': [] if method == 'getUpdates' else True}).encode()
    else:
        raise AssertionError(f'Unexpected network request: {url}')
    response = io.BytesIO(body)
    response.headers = Message()
    return response


urllib.request.urlopen = fake_urlopen
storage.initialize_database(bot.DATABASE_FILE, bot.STATE_FILE, [])
storage.set_subscriptions(bot.DATABASE_FILE, 1, {'catalog:fixture:fixture|group'})
threading.Thread(target=bot.main, daemon=True).start()
deadline = time.monotonic() + 20
ready = None
while time.monotonic() < deadline:
    try:
        with original_urlopen(f'http://127.0.0.1:{bot.STATUS_WEB_PORT}/readyz', timeout=2) as response:
            ready = json.load(response)
        if ready['ok'] and 'sendRichMessage' in calls:
            break
    except OSError:
        pass
    time.sleep(0.1)
else:
    raise SystemExit(f'Service did not become ready: {ready}; calls={calls}')

with original_urlopen(f'http://127.0.0.1:{bot.STATUS_WEB_PORT}/api/status?all=1&compact=1') as response:
    status = json.load(response)
assert status['coverage']['problem_routes'] == 0, status
assert len(status['cities'][0]['excursions']) == 1, status
with storage._connection(bot.DATABASE_FILE) as connection:
    delivered = connection.execute('SELECT state, sent_at FROM notification_outbox').fetchone()
assert delivered['state'] == 'sent' and delivered['sent_at'], dict(delivered)
print(json.dumps({'ready': ready['ok'], 'schema_version': storage.SCHEMA_VERSION,
                  'coverage': status['coverage'], 'notification': dict(delivered),
                  'external_network': 'disabled'}, ensure_ascii=False))
