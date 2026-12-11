"""Comparable offline timings; uses only temporary databases and bundled catalog."""
import json
import platform
import statistics
import sys
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import bot
import storage


def run(repeats=9):
    routes = bot.catalog_booking_routes()
    result = {'python': sys.version, 'platform': platform.platform(), 'repeats': repeats,
              'routes': len(routes), 'enqueue_ms': {}}
    with tempfile.TemporaryDirectory() as directory:
        db = Path(directory) / 'bench.sqlite3'
        storage.initialize_database(db, Path(directory) / 'absent.json', [])
        snapshots = {route['status_key']: {'state': 'available', 'slots': [
            {'date': '01.01.2099', 'time': '14:00', 'seats': 3}], 'checked_epoch': time.time()}
            for route in routes}
        storage.save_statuses(db, snapshots)
        with patch.object(bot, 'DATABASE_FILE', db):
            api_times, counts = [], []
            for _ in range(repeats):
                with patch.object(bot, 'route_status_view', wraps=bot.route_status_view) as status_view:
                    start = time.perf_counter()
                    bot.web_all_status_payload(compact=True)
                    api_times.append((time.perf_counter() - start) * 1000)
                    counts.append(status_view.call_count)
            result.update(api_ms=statistics.median(api_times), route_status_view_calls=counts)
            route = routes[0]
            for count in (1, 100):
                for chat in range(count):
                    storage.set_subscriptions(db, chat, route['subscription_keys'])
                samples = []
                for _ in range(repeats):
                    bot.SITE_LAST_CHECKED.clear()
                    bot.SITE_RETRY_AFTER.clear()
                    state = {'statuses': {}}
                    with patch.object(bot, 'fetch_page', return_value=(('', route['mode']), snapshots[route['status_key']])):
                        start = time.perf_counter()
                        bot._check_site_route(route, 0, state, 900)
                        samples.append((time.perf_counter() - start) * 1000)
                result['enqueue_ms'][str(count)] = statistics.median(samples)
    return result


if __name__ == '__main__':
    print(json.dumps(run(), ensure_ascii=False, indent=2))
