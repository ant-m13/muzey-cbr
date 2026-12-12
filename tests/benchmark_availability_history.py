"""Compare history pagination with and without collecting the city list."""

import json
import platform
import statistics
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import storage


EVENT_COUNT = 50_000
CITY_COUNT = 50
PAGE_SIZE = 30
REPEATS = 9
STARTED_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


def create_database(database_path: Path) -> None:
    storage.initialize_database(database_path, database_path.parent / 'absent-state.json', [])
    with storage._connection(database_path) as connection, storage._transaction(connection):
        for event_number in range(EVENT_COUNT):
            city_number = event_number % CITY_COUNT
            event_id = f'benchmark-{event_number:08d}'
            city_code = f'city-{city_number:02d}'
            city_name = f'Город {city_number:02d}'
            city_tag = f'#Город_{city_number:02d}'
            excursion_name = f'Экскурсия {event_number:08d}'
            detected_at = (STARTED_AT + timedelta(seconds=event_number)).isoformat(timespec='microseconds')
            connection.execute(
                """INSERT INTO availability_history
                    (event_id, detected_at, status_key, mode, record_type, previous_state,
                     previous_slots_json, new_state, new_slots_json, search_text)
                VALUES (?, ?, ?, 'group', 'initial', NULL, NULL, 'none', '[]', ?)""",
                (event_id, detected_at, f'status-{event_number}',
                 f'{excursion_name.casefold()} {city_name.casefold()} {city_tag.casefold()}'),
            )
            connection.execute(
                """INSERT INTO availability_history_associations
                    (event_id, city_code, city_name, city_tag, city_name_search, city_tag_search,
                     excursion_key, excursion_name, excursion_name_search, description_url, booking_url)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', '')""",
                (event_id, city_code, city_name, city_tag, city_name.casefold(), city_tag.casefold(),
                 f'excursion-{event_number}', excursion_name, excursion_name.casefold()),
            )


def without_cities(result: dict) -> dict:
    return {key: value for key, value in result.items() if key != 'cities'}


def measure(database_path: Path, filters: dict, include_cities: bool) -> tuple[float, dict]:
    started = time.perf_counter()
    result = storage.get_availability_history(
        database_path,
        limit=PAGE_SIZE,
        include_cities=include_cities,
        **filters,
    )
    return (time.perf_counter() - started) * 1000, result


def run() -> dict:
    operations = {
        'first_page': {},
        'city': {'city': 'city-00'},
        'search_without_matches': {'query': 'no-such-excursion'},
    }
    report = {
        'python': sys.version,
        'sqlite': storage.sqlite3.sqlite_version,
        'platform': platform.platform(),
        'events': EVENT_COUNT,
        'associations': EVENT_COUNT,
        'cities': CITY_COUNT,
        'page_size': PAGE_SIZE,
        'repeats': REPEATS,
        'median_ms': {},
        'responses_match_except_cities': {},
    }
    with tempfile.TemporaryDirectory() as directory:
        database_path = Path(directory) / 'history.sqlite3'
        create_database(database_path)
        for name, filters in operations.items():
            samples = {'with_cities': [], 'without_cities': []}
            for repeat in range(REPEATS):
                order = (True, False) if repeat % 2 == 0 else (False, True)
                responses = {}
                for include_cities in order:
                    elapsed, result = measure(database_path, filters, include_cities)
                    variant = 'with_cities' if include_cities else 'without_cities'
                    samples[variant].append(elapsed)
                    responses[variant] = result
                if without_cities(responses['with_cities']) != responses['without_cities']:
                    raise RuntimeError(f'Ответы различаются для операции {name}.')
            report['median_ms'][name] = {
                variant: round(statistics.median(values), 3)
                for variant, values in samples.items()
            }
            report['responses_match_except_cities'][name] = True
    return report


if __name__ == '__main__':
    print(json.dumps(run(), ensure_ascii=False, indent=2))
