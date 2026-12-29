"""Telegram watcher for the Bank of Russia Museum excursion booking pages."""

from __future__ import annotations

import hashlib
import heapq
import hmac
import html
import http.client
import ipaddress
import json
import math
import os
import queue
import random
import re
import socket
import sqlite3
import statistics
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from html.parser import HTMLParser
from pathlib import Path
from zoneinfo import ZoneInfo

import storage


MOSCOW = ZoneInfo("Europe/Moscow")


def _schedule_seconds(name: str, default: int, allow_zero: bool = False) -> int:
    value = os.environ.get(name, str(default)).strip()
    try:
        seconds = int(value)
    except ValueError as error:
        raise ValueError(f"{name} должен содержать целое число секунд.") from error
    if seconds < 0 or (seconds == 0 and not allow_zero):
        raise ValueError(f"{name} должен быть положительным числом секунд.")
    return seconds


def _schedule_time(name: str, default: str) -> tuple[int, int]:
    value = os.environ.get(name, default).strip()
    if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", value):
        raise ValueError(f"{name} должен быть задан в формате ЧЧ:ММ.")
    hour, minute = map(int, value.split(":"))
    return hour, minute


def _positive_days(name: str, default: int) -> int:
    value = os.environ.get(name, str(default)).strip()
    try:
        days = int(value)
    except ValueError:
        days = 0
    if days >= 1:
        return days
    print(
        f"Предупреждение: {name} должен содержать положительное целое число дней; "
        f"используется значение по умолчанию {default}.",
        flush=True,
    )
    return default


def _positive_seconds_fallback(name: str, default: int) -> int:
    value = os.environ.get(name, str(default)).strip()
    try:
        seconds = int(value)
    except ValueError:
        seconds = 0
    if 1 <= seconds <= 86_400:
        return seconds
    print(
        f"Предупреждение: {name} должен содержать целое число от 1 до 86400 секунд; "
        f"используется значение по умолчанию {default}.",
        flush=True,
    )
    return default


def _channel_availability_mode(name: str, default: str = "all_changes") -> str:
    value = os.environ.get(name, default).strip().lower()
    if value in {"all_changes", "increases_only"}:
        return value
    print(
        f"Предупреждение: {name} должен быть all_changes или increases_only; "
        f"используется значение по умолчанию {default}.",
        flush=True,
    )
    return default


SITE_REFRESH_SECONDS = _schedule_seconds("SITE_REFRESH_SECONDS", 15 * 60)
SITE_FAST_REFRESH_SECONDS = _schedule_seconds("SITE_FAST_REFRESH_SECONDS", 60)
POLL_SECONDS = SITE_FAST_REFRESH_SECONDS
SITE_NIGHT_REFRESH_SECONDS = _schedule_seconds("SITE_NIGHT_REFRESH_SECONDS", 0, allow_zero=True)
SITE_NIGHT_START = _schedule_time("SITE_NIGHT_START", "00:00")
SITE_NIGHT_END = _schedule_time("SITE_NIGHT_END", "08:00")
AVAILABILITY_HISTORY_DAYS = _positive_days("AVAILABILITY_HISTORY_DAYS", 90)
NOTIFICATION_DIGEST_SILENCE_SECONDS = _positive_seconds_fallback(
    "NOTIFICATION_DIGEST_SILENCE_SECONDS", 60
)
NOTIFICATION_DIGEST_MAX_SECONDS = _positive_seconds_fallback("NOTIFICATION_DIGEST_MAX_SECONDS", 300)
if NOTIFICATION_DIGEST_SILENCE_SECONDS > NOTIFICATION_DIGEST_MAX_SECONDS:
    print(
        "Предупреждение: NOTIFICATION_DIGEST_SILENCE_SECONDS превышает "
        "NOTIFICATION_DIGEST_MAX_SECONDS; время тишины сокращено до предельного окна.",
        flush=True,
    )
    NOTIFICATION_DIGEST_SILENCE_SECONDS = NOTIFICATION_DIGEST_MAX_SECONDS
TELEGRAM_CHANNEL_AVAILABILITY_MODE = _channel_availability_mode(
    "TELEGRAM_CHANNEL_AVAILABILITY_MODE"
)
if SITE_NIGHT_START == SITE_NIGHT_END:
    raise ValueError("SITE_NIGHT_START и SITE_NIGHT_END должны отличаться.")

STATUS_STALE_SECONDS = SITE_REFRESH_SECONDS * 2
SITE_WRITE_RETRY_SECONDS = 30
MONITORING_ERROR_NOTIFICATION_THRESHOLD = 3
WATCH_START = (10, 0)
WATCH_END = (18, 0)
BOT_DATA_DIR = Path(os.environ.get("BOT_DATA_DIR", Path(__file__).parent))
STATE_FILE = BOT_DATA_DIR / "state.json"
DATABASE_FILE = BOT_DATA_DIR / "bot.sqlite3"
STATUS_WEB_PORT = int(os.environ.get("STATUS_WEB_PORT", "8080"))
STATUS_WEB_FILE = Path(__file__).parent / "web" / "index.html"
SETTINGS_WEB_FILE = Path(__file__).parent / "web" / "settings.html"
PRIVACY_WEB_FILE = Path(__file__).parent / "web" / "privacy.html"
CHANGES_WEB_FILE = Path(__file__).parent / "web" / "changes.html"
CATALOG_BUNDLED_FILE = Path(__file__).parent / "catalog.json"
STATUS_WEB_URL = os.environ.get("STATUS_WEB_URL", "").strip().rstrip("/")
PUBLIC_SITE_URL = "https://muzey-cbr.ru/"
PUBLIC_CHANNEL_URL = "https://t.me/ExcursionsCBR"
TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
ADMIN_IDS = {value.strip() for value in os.environ.get("TELEGRAM_ADMIN_IDS", "").split(",") if value.strip()}
TELEGRAM_ADMIN_CHANNEL_ID = os.environ.get("TELEGRAM_ADMIN_CHANNEL_ID", "").strip()
TELEGRAM_STATUS_LAYOUT = os.environ.get("TELEGRAM_STATUS_LAYOUT", "vertical").strip().lower()
if TELEGRAM_STATUS_LAYOUT not in {"table", "vertical"}:
    raise ValueError("TELEGRAM_STATUS_LAYOUT должен быть равен table или vertical.")
TELEGRAM_MAX_DOCUMENT_BYTES = 50_000_000
TELEGRAM_RICH_MESSAGE_MAX_BYTES = 30_000
TELEGRAM_RICH_MESSAGE_MAX_BLOCKS = 500

# Used only to migrate existing Nizhny Novgorod subscription keys.
EXCURSIONS = {
    "Занимательные истории из жизни денег": {
        "individual": "https://museum.cbr.ru/excursions/zanimatelnye-istorii-iz-zhizni-deneg_nizhniy_novgorod/reservation-individual/",
        "group": "https://museum.cbr.ru/excursions/zanimatelnye-istorii-iz-zhizni-deneg_nizhniy_novgorod/reservation-group/",
    },
    "Мастер-класс «Нескучное деньговедение»": {
        "individual": "https://museum.cbr.ru/excursions/master-klass-neskuchnoe-dengovedenie/reservation-individual/",
        "group": "https://museum.cbr.ru/excursions/master-klass-neskuchnoe-dengovedenie/reservation-group/",
    },
    "Музейная игра «Карманные деньги»": {
        "individual": "https://museum.cbr.ru/excursions/muzeynaya-igra-karmannye-dengi/reservation-individual/",
        "group": "https://museum.cbr.ru/excursions/muzeynaya-igra-karmannye-dengi/reservation-group/",
    },
    "История русских денег: от монет до пластиковых карт": {
        "individual": "https://museum.cbr.ru/excursions/istoriya-russkikh-deneg-ot-monet-do-plastikovykh-kart/reservation-individual/",
        "group": "https://museum.cbr.ru/excursions/istoriya-russkikh-deneg-ot-monet-do-plastikovykh-kart/reservation-group/",
    },
    "Банковский терем: дом на Покровке": {
        "individual": "https://museum.cbr.ru/excursions/bankovskiy-terem-dom-na-pokrovke/reservation-individual/",
        "group": "https://museum.cbr.ru/excursions/bankovskiy-terem-dom-na-pokrovke/reservation-group/",
    },
    "История банковского дела в Нижнем Новгороде": {
        "individual": "https://museum.cbr.ru/excursions/istoriya-bankovskogo-dela-v-nizhnem-novgorode/reservation-individual/",
        "group": "https://museum.cbr.ru/excursions/istoriya-bankovskogo-dela-v-nizhnem-novgorode/reservation-group/",
    },
}

NO_SLOTS = "К сожалению, нет доступного времени для записи в этом месяце"
CATALOG_LOCK = threading.Lock()
SITE_CHECK_LOCK = threading.Lock()
SITE_CHECK_REQUESTED = threading.Event()
STATUS_LOCK = threading.Lock()
ADMIN_BACKUP_LOCK = threading.Lock()
STORAGE_HEALTH_LOCK = threading.Lock()
STORAGE_HEALTH = {"ok": False, "last_error": "База данных ещё не проверена."}
DATABASE_READY = False
SCHEDULER_LOCK = threading.Lock()
SCHEDULER = {
    "state": "starting",
    "heartbeat_epoch": 0.0,
    "successful_checks": 0,
    "failed_checks": 0,
    "last_scan_epoch": 0.0,
    "last_error": "",
    "restart_count": 0,
}
SITE_IN_PROGRESS: set[str] = set()
SITE_LAST_CHECKED: dict[str, float] = {}
SITE_LAST_ATTEMPT_EPOCH: dict[str, float] = {}
SITE_SCHEDULED: dict[str, tuple[int, int]] = {}
SITE_RETRY_AFTER: dict[str, float] = {}
SITE_FAILURE_COUNTS: dict[str, int] = {}
class RouteQueue(queue.PriorityQueue):
    """Serve at most three fast tasks before an ordinary task already waiting."""

    def __init__(self):
        super().__init__()
        self.fast_streak = 0

    def _get(self):
        if self.queue[0][0] != -1 and self.fast_streak >= 3:
            ordinary = [(item[1], index) for index, item in enumerate(self.queue) if item[0] == 1]
            if ordinary:
                _, index = min(ordinary)
                item = self.queue.pop(index)
                heapq.heapify(self.queue)
            else:
                item = super()._get()
        else:
            item = super()._get()
        priority = item[0]
        self.fast_streak = self.fast_streak + 1 if priority == 0 else 0
        return item

    def record_served(self, priority: int) -> None:
        # Kept for older callers; _get accounts for the item while holding mutex.
        return None

    def remove_url(self, url: str) -> None:
        with self.mutex:
            retained = [item for item in self.queue if item[2]['url'] != url]
            removed = len(self.queue) - len(retained)
            if removed:
                self.queue[:] = retained
                heapq.heapify(self.queue)
                self.unfinished_tasks -= removed
                if self.unfinished_tasks == 0:
                    self.all_tasks_done.notify_all()


SITE_ROUTE_QUEUE: queue.PriorityQueue = RouteQueue()
SITE_QUEUE_SEQUENCE = 0
SITE_QUEUE_WORKERS_STARTED = False
SITE_QUEUE_THREADS: list[threading.Thread] = []
OUTBOX_THREAD: threading.Thread | None = None
SITE_FAST_URLS: set[str] = set()
SITE_PRIORITY_REQUESTS: set[str] = set()
SITE_ENQUEUED: dict[str, float] = {}
SITE_ACTIVE_SINCE: dict[str, float] = {}
SERVICE_STARTED = time.time()
OUTBOX_HEARTBEAT = 0.0
LAST_DELIVERY_EPOCH = 0.0
TELEGRAM_POLL = {'state': 'starting', 'last_success_epoch': 0.0, 'pause_until': 0.0, 'last_error': ''}
TELEGRAM_DELIVERY = {'state': 'running', 'pause_until': 0.0, 'last_error': ''}
TELEGRAM_AUTH_RETRY_SECONDS = 30
PERFORMANCE_SAMPLE_LIMIT = 2048


class RoutePerformanceMetrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.started_at = time.time()
        self._samples = {
            mode: {
                metric: deque(maxlen=PERFORMANCE_SAMPLE_LIMIT)
                for metric in ('queue_wait', 'museum_response', 'delivery')
            }
            for mode in ('ordinary', 'fast')
        }
        self._counters = {mode: {} for mode in ('ordinary', 'fast')}

    def observe(self, mode: str, metric: str, seconds: float) -> None:
        with self._lock:
            self._samples[mode][metric].append(max(0.0, seconds))

    def increment(self, mode: str, counter: str) -> None:
        with self._lock:
            counters = self._counters[mode]
            counters[counter] = counters.get(counter, 0) + 1

    def snapshot(self) -> dict:
        with self._lock:
            result = {'started_at': self.started_at, 'modes': {}}
            for mode, metrics in self._samples.items():
                mode_result = {'counters': dict(self._counters[mode]), 'durations': {}}
                for metric, samples in metrics.items():
                    ordered = sorted(samples)
                    if ordered:
                        mode_result['durations'][metric] = {
                            'median': statistics.median(ordered),
                            'p95': ordered[max(0, math.ceil(len(ordered) * 0.95) - 1)],
                            'samples': len(ordered),
                        }
                    else:
                        mode_result['durations'][metric] = None
                result['modes'][mode] = mode_result
            return result


ROUTE_PERFORMANCE = RoutePerformanceMetrics()


def route_performance_mode(url: str = '', priority: int | None = None) -> str:
    if priority is not None:
        return 'fast' if priority in (-1, 0) else 'ordinary'
    with SITE_CHECK_LOCK:
        return 'fast' if url in SITE_FAST_URLS else 'ordinary'


def notification_performance_mode(notification: dict) -> str:
    route = catalog_index(CATALOG)['by_status'].get(notification.get('status_key', ''), {})
    return route_performance_mode(route.get('url', ''))


def record_notification_cancellations(status_keys: list[str]) -> None:
    for status_key in status_keys:
        mode = notification_performance_mode({'status_key': status_key})
        ROUTE_PERFORMANCE.increment(mode, 'cancelled')


class TelegramAPIError(Exception):
    def __init__(self, method: str, error_code: int, description: str, parameters: dict | None = None):
        super().__init__(f"{method}: HTTP Error {error_code}: {description}")
        self.method = method
        self.error_code = error_code
        self.description = description
        self.parameters = parameters or {}

    @property
    def retry_after(self) -> float | None:
        value = self.parameters.get("retry_after")
        try:
            seconds = float(value) if value is not None else None
            return max(0, seconds) if seconds is not None and math.isfinite(seconds) else None
        except (TypeError, ValueError):
            return None


class TelegramTransportError(OSError):
    def __init__(self, method: str, reason: str | None = None):
        detail = method if reason is None else f"{method}: {reason}"
        super().__init__(detail)
        self.method = method if reason is not None else ""


def set_storage_health(error: Exception | None = None, component: str = 'general') -> None:
    with STORAGE_HEALTH_LOCK:
        errors = STORAGE_HEALTH.setdefault('errors', {})
        if error is None:
            errors.pop(component, None)
        else:
            errors[component] = str(error)[:1000]
        STORAGE_HEALTH['ok'] = not errors
        STORAGE_HEALTH['last_error'] = '; '.join(errors.values())


def update_scheduler(**changes) -> dict:
    with SCHEDULER_LOCK:
        SCHEDULER.update(changes)
        return dict(SCHEDULER)


def scheduler_snapshot() -> dict:
    with SCHEDULER_LOCK:
        return dict(SCHEDULER)


def record_scheduler_scan(successful: int, failed: int, error: str = "") -> None:
    with SCHEDULER_LOCK:
        SCHEDULER["successful_checks"] += successful
        SCHEDULER["failed_checks"] += failed
        SCHEDULER["last_scan_epoch"] = time.time()
        SCHEDULER["last_error"] = error


def load_catalog_snapshot() -> dict:
    try:
        catalog = json.loads(CATALOG_BUNDLED_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise RuntimeError(f"Не удалось загрузить каталог {CATALOG_BUNDLED_FILE}: {error}") from error
    from catalog import validate_catalog
    validate_catalog(catalog)
    return catalog


CATALOG = load_catalog_snapshot()


def catalog_excursion_key(city: dict, excursion: dict) -> str:
    city_code = str(city.get("code") or "unknown")
    excursion_id = str(excursion.get("id") or "")
    if not excursion_id:
        excursion_id = hashlib.sha256(
            f"{excursion.get('name', '')}\n{excursion.get('description_url', '')}".encode("utf-8")
        ).hexdigest()[:20]
    return f"catalog:{city_code}:{excursion_id}"


def valid_reservation_url(url: str, mode: str) -> bool:
    if mode not in ("group", "individual") or not url:
        return False
    parsed_url = urllib.parse.urlsplit(url)
    return (
        parsed_url.scheme == "https"
        and parsed_url.netloc == "museum.cbr.ru"
        and re.search(rf"/reservation-{mode}/?$", parsed_url.path) is not None
    )


def catalog_excursion_entries(catalog: dict | None = None) -> list[dict]:
    if catalog is None:
        with CATALOG_LOCK:
            catalog = CATALOG
    return catalog_index(catalog)['entries']


def _catalog_entries(catalog: dict) -> list[dict]:
    entries = []
    for city in catalog.get("cities", []):
        for excursion in city.get("excursions", []):
            reservation_urls = {
                mode: url
                for mode, url in (excursion.get("reservation_urls") or {}).items()
                if valid_reservation_url(url, mode)
            }
            entries.append({
                "key": catalog_excursion_key(city, excursion),
                "city_code": str(city.get("code") or ""),
                "city_name": str(city.get("name") or ""),
                "city_suspended": bool(city.get("suspended")),
                "id": str(excursion.get("id") or ""),
                "name": str(excursion.get("name") or "Без названия"),
                "description_url": str(excursion.get("description_url") or ""),
                "target_audience": excursion.get("target_audience") or [],
                "duration": str(excursion.get("duration") or ""),
                "reservation_urls": reservation_urls,
            })
    return entries


def subscription_key(excursion_key: str, mode: str) -> str:
    return f"{excursion_key}|{mode}"


def city_hashtag(city_name: str) -> str:
    tag = re.sub(r"\W+", "_", city_name, flags=re.UNICODE).strip("_")
    return f"#{tag}" if tag else ""


def availability_history_associations(route: dict) -> list[dict]:
    entries = catalog_index(CATALOG)['selections']
    associations = []
    for selection in sorted(route.get('subscription_keys', set())):
        entry = entries.get(selection)
        if not entry or entry['reservation_urls'].get(route['mode']) != route['url']:
            continue
        associations.append({
            'city_code': entry['city_code'],
            'city_name': entry['city_name'],
            'city_tag': city_hashtag(entry['city_name']),
            'excursion_key': entry['key'],
            'excursion_name': entry['name'],
            'description_url': entry['description_url'],
            'booking_url': route['url'],
        })
    return associations


def legacy_subscription_key_mapping() -> dict[str, str]:
    entries = catalog_excursion_entries()
    mapping = {}
    for legacy_name, modes in EXCURSIONS.items():
        match = next(
            (
                entry
                for entry in entries
                if all(entry["reservation_urls"].get(mode) == url for mode, url in modes.items())
            ),
            None,
        )
        if match is None:
            match = next(
                (
                    entry
                    for entry in entries
                    if entry["city_code"] == "nizhniy-novgorod" and entry["name"] == legacy_name
                ),
                None,
            )
        if match:
            mapping[legacy_name] = match["key"]
    return mapping


def site_status_key(url: str, mode: str) -> str:
    route_hash = hashlib.sha256(url.encode("utf-8")).hexdigest()
    return f"site:{route_hash}|{mode}"


def catalog_booking_routes(catalog: dict | None = None) -> list[dict]:
    if catalog is None:
        with CATALOG_LOCK:
            catalog = CATALOG
    return catalog_index(catalog)['routes']


def catalog_index(catalog: dict) -> dict:
    # Catalogs are immutable after loading. Identity also supports test replacement.
    global _CATALOG_INDEX_SOURCE, _CATALOG_INDEX
    with CATALOG_INDEX_LOCK:
        if _CATALOG_INDEX_SOURCE is catalog:
            return _CATALOG_INDEX
        entries = _catalog_entries(catalog)
        routes = _catalog_routes(entries)
        _CATALOG_INDEX = {
            'entries': entries, 'routes': routes,
            'entry_order': {entry['key']: number for number, entry in enumerate(entries)},
            'by_city': {str(city['code']): [entry for entry in entries if entry['city_code'] == str(city['code'])]
                        for city in catalog.get('cities', [])},
            'cities': {str(city['code']): city for city in catalog.get('cities', [])},
            'selections': {subscription_key(entry['key'], mode): entry for entry in entries
                           for mode in entry['reservation_urls']},
            'by_status': {route['status_key']: route for route in routes},
            'by_url': {route['url']: route for route in routes},
        }
        _CATALOG_INDEX_SOURCE = catalog
        return _CATALOG_INDEX


CATALOG_INDEX_LOCK = threading.Lock()
_CATALOG_INDEX_SOURCE = None
_CATALOG_INDEX = {}


def _catalog_routes(entries: list[dict]) -> list[dict]:
    routes = {}
    for entry in entries:
        if entry["city_suspended"]:
            continue
        for mode, url in entry["reservation_urls"].items():
            route = routes.setdefault(url, {
                "url": url,
                "mode": mode,
                "status_key": site_status_key(url, mode),
                "subscription_keys": set(),
            })
            route["subscription_keys"].add(subscription_key(entry["key"], mode))
    return list(routes.values())


def selected_catalog_entries(subscriptions: set[str] | None) -> list[dict]:
    index = catalog_index(CATALOG)
    if subscriptions is None:
        return index['entries']
    selected_keys = set()
    for selection in subscriptions:
        excursion_key, separator, mode = selection.rpartition('|')
        if separator and mode in ('group', 'individual'):
            selected_keys.add(excursion_key)
    entries = {entry['key']: entry for entry in index['entries'] if entry['key'] in selected_keys}
    return sorted(entries.values(), key=lambda entry: index['entry_order'][entry['key']])


def selected_status_keys(subscriptions: set[str]) -> set[str]:
    status_keys = set()
    for entry in selected_catalog_entries(subscriptions):
        for mode, url in entry['reservation_urls'].items():
            if subscription_key(entry['key'], mode) in subscriptions:
                status_keys.add(site_status_key(url, mode))
    return status_keys


def selected_bot_urls() -> set[str]:
    subscriptions = storage.get_all_subscription_keys(DATABASE_FILE)
    return {
        route["url"]
        for route in catalog_booking_routes()
        if route["subscription_keys"] & subscriptions
    }


def load_state() -> dict:
    return {"statuses": storage.get_statuses(DATABASE_FILE)}


def _telegram_retry_after(headers) -> float | None:
    value = headers.get('Retry-After') if headers else None
    if not value:
        return None
    try:
        delay = float(value)
    except (TypeError, ValueError):
        try:
            delay = parsedate_to_datetime(value).timestamp() - time.time()
        except (TypeError, ValueError, OverflowError):
            return None
    return max(0, delay) if math.isfinite(delay) else None


def _decode_telegram_response(
    method: str,
    response_body: bytes,
    http_status: int = 200,
    http_reason: str = '',
    headers=None,
) -> dict:
    try:
        payload = json.loads(response_body.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        if http_status >= 400:
            parameters = {}
            retry_after = _telegram_retry_after(headers)
            if retry_after is not None:
                parameters['retry_after'] = retry_after
            raise TelegramAPIError(method, http_status, http_reason or 'Ошибка HTTP Telegram', parameters) from error
        raise TelegramTransportError(method, 'ответ содержит некорректный JSON') from error
    if not isinstance(payload, dict) or not isinstance(payload.get('ok'), bool):
        if http_status >= 400:
            parameters = {}
            retry_after = _telegram_retry_after(headers)
            if retry_after is not None:
                parameters['retry_after'] = retry_after
            raise TelegramAPIError(method, http_status, http_reason or 'Ошибка HTTP Telegram', parameters)
        raise TelegramTransportError(method, 'ответ имеет неожиданную структуру')
    if not payload['ok']:
        error_code = payload.get('error_code', http_status)
        if isinstance(error_code, bool) or not isinstance(error_code, int):
            error_code = http_status
        parameters = payload.get('parameters')
        if not isinstance(parameters, dict):
            parameters = {}
        retry_after = _telegram_retry_after(headers)
        if retry_after is not None:
            parameters = {**parameters, 'retry_after': parameters.get('retry_after', retry_after)}
        raise TelegramAPIError(
            method,
            error_code,
            str(payload.get('description') or http_reason or 'Ошибка Telegram API'),
            parameters,
        )
    if 'result' not in payload:
        raise TelegramTransportError(method, 'в ответе отсутствует результат')
    if method == 'getUpdates':
        updates = payload['result']
        if not isinstance(updates, list) or any(
            not isinstance(update, dict)
            or isinstance(update.get('update_id'), bool)
            or not isinstance(update.get('update_id'), int)
            or update['update_id'] < 0
            for update in updates
        ):
            raise TelegramTransportError(method, 'список обновлений имеет неожиданную структуру')
    return payload


def telegram(method: str, data: dict | None = None, timeout: int = 35) -> dict:
    encoded = {
        key: json.dumps(value, ensure_ascii=False) if isinstance(value, (dict, list)) else value
        for key, value in (data or {}).items()
    }
    request = urllib.request.Request(
        f"https://api.telegram.org/bot{TOKEN}/{method}",
        data=urllib.parse.urlencode(encoded).encode("utf-8"),
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            response_body = response.read()
        return _decode_telegram_response(method, response_body)
    except urllib.error.HTTPError as error:
        try:
            try:
                response_body = error.read()
            except http.client.HTTPException:
                response_body = b''
        finally:
            error.close()
        try:
            return _decode_telegram_response(method, response_body, error.code, str(error.reason), error.headers)
        except TelegramAPIError as api_error:
            raise api_error from error
    except http.client.HTTPException as error:
        raise TelegramTransportError(method, 'неполный HTTP-ответ') from error


def telegram_send_document(chat_id: int | str, document_path: Path, caption: str) -> dict:
    boundary = f"TelegramBoundary{uuid.uuid4().hex}"
    parts = bytearray()
    for name, value in (("chat_id", str(chat_id)), ("caption", caption)):
        field_header = (
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
        )
        parts.extend(field_header.encode("utf-8"))
    document_header = (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"document\"; "
        f"filename=\"{document_path.name}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
    )
    parts.extend(document_header.encode("utf-8"))
    ending = f"\r\n--{boundary}--\r\n".encode("ascii")
    content_length = len(parts) + document_path.stat().st_size + len(ending)
    connection = http.client.HTTPSConnection("api.telegram.org", timeout=120)
    try:
        connection.putrequest("POST", f"/bot{TOKEN}/sendDocument")
        connection.putheader("Content-Type", f"multipart/form-data; boundary={boundary}")
        connection.putheader("Content-Length", str(content_length))
        connection.endheaders()
        connection.send(parts)
        with document_path.open("rb") as document:
            while chunk := document.read(1024 * 1024):
                connection.send(chunk)
        connection.send(ending)
        response = connection.getresponse()
        try:
            response_body = response.read()
        except http.client.HTTPException as error:
            raise TelegramTransportError('sendDocument', 'неполный HTTP-ответ') from error
        return _decode_telegram_response(
            'sendDocument', response_body, response.status, response.reason, response.headers
        )
    except http.client.HTTPException as error:
        raise TelegramTransportError('sendDocument', 'неполный HTTP-ответ') from error
    finally:
        connection.close()


def send_message(
    chat_id: int | str,
    message: str,
    parse_mode: str | None = None,
    reply_markup: dict | None = None,
) -> None:
    data = {"chat_id": chat_id, "text": message, "disable_web_page_preview": "true"}
    if parse_mode:
        data["parse_mode"] = parse_mode
    if reply_markup:
        data["reply_markup"] = reply_markup
    telegram("sendMessage", data)


def send_rich_message(
    chat_id: int | str,
    message_html: str,
    reply_markup: dict | None = None,
) -> dict:
    data = {
        "chat_id": chat_id,
        "rich_message": {"html": message_html},
    }
    if reply_markup:
        data["reply_markup"] = reply_markup
    return telegram("sendRichMessage", data)


def digest_pagination_keyboard(digest_id: str, page_index: int, page_count: int) -> dict | None:
    if page_count <= 1:
        return None
    buttons = []
    if page_index > 0:
        buttons.append({
            "text": "Назад",
            "callback_data": f"digest:{digest_id}:{page_index - 1}",
        })
    if page_index + 1 < page_count:
        buttons.append({
            "text": "Дальше",
            "callback_data": f"digest:{digest_id}:{page_index + 1}",
        })
    return {"inline_keyboard": [buttons]} if buttons else None


def command_keyboard(chat_id: int | str) -> dict:
    rows = [
        [{"text": "/settings"}, {"text": "/status"}],
        [{"text": "/stop"}],
    ]
    if str(chat_id) in ADMIN_IDS:
        rows[1].append({"text": "/admin"})
    return {
        "keyboard": rows,
        "resize_keyboard": True,
        "is_persistent": True,
        "input_field_placeholder": "Выберите команду",
    }


def available_page_url() -> str:
    parts = urllib.parse.urlsplit(STATUS_WEB_URL)
    query = dict(urllib.parse.parse_qsl(parts.query, keep_blank_values=True))
    query["view"] = "available"
    return urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(query)))


def settings_web_url() -> str:
    parts = urllib.parse.urlsplit(STATUS_WEB_URL)
    return urllib.parse.urlunsplit(parts._replace(
        path=f"{parts.path.rstrip('/')}/settings",
        query="",
        fragment="",
    ))


def privacy_web_url() -> str:
    parts = urllib.parse.urlsplit(STATUS_WEB_URL)
    return urllib.parse.urlunsplit(parts._replace(
        path=f"{parts.path.rstrip('/')}/privacy",
        query="",
        fragment="",
    ))


def privacy_message() -> str:
    lines = [
        "Данные и конфиденциальность",
        "Бот хранит ваш числовой Telegram ID, выбранные экскурсии и типы записи, а также настройки уведомлений.",
        "Имя пользователя и username в базе бота не сохраняются.",
        "Данные остаются в рабочей базе, пока вы не отправите /delete_me.",
        "Команда /stop выключает уведомления, сохраняя настройки. Команда /delete_me удаляет профиль, подписки и ожидающие уведомления из рабочей базы.",
        "Ранее отправленные или находившиеся в отправке сообщения и архивные резервные копии этой командой не удаляются.",
    ]
    if STATUS_WEB_URL:
        lines.append(f"Подробности: {privacy_web_url()}")
    return "\n".join(lines)


def welcome_message() -> str:
    site_url = html.escape(STATUS_WEB_URL or PUBLIC_SITE_URL, quote=True)
    channel_url = html.escape(PUBLIC_CHANNEL_URL, quote=True)
    return (
        "👋 <b>Бот экскурсий Музея Банка России</b>\n\n"
        "Подпишитесь на уведомления о появлении свободных мест. "
        "В настройках можно выбрать город, экскурсии и тип записи.\n\n"
        f'📢 <a href="{channel_url}">Канал с обновлениями</a>\n'
        f'🌐 <a href="{site_url}">Сайт с расписанием и историей доступности</a>\n\n'
        "Быстрые команды доступны на клавиатуре ниже."
    )


def configure_bot_commands() -> None:
    commands = [
        {"command": "start", "description": "Открыть настройки уведомлений"},
        {"command": "settings", "description": "Настроить уведомления"},
        {"command": "status", "description": "Показать доступность и время проверки"},
        {"command": "stop", "description": "Выключить уведомления"},
        {"command": "privacy", "description": "Данные и конфиденциальность"},
        {"command": "delete_me", "description": "Удалить мои данные бота"},
    ]
    telegram("setMyCommands", {"commands": commands})
    admin_commands = commands + [
        {"command": "admin", "description": "Статистика бота"},
    ]
    for admin_id in sorted(ADMIN_IDS):
        try:
            chat_id = int(admin_id)
        except ValueError:
            continue
        telegram("setMyCommands", {
            "commands": admin_commands,
            "scope": {"type": "chat", "chat_id": chat_id},
        })


def subscription_keyboard(subscriptions: set[str], monitoring_errors_enabled: bool = False) -> dict:
    rows = []
    if STATUS_WEB_URL:
        rows.append([{
            "text": "⚙️ Настроить уведомления",
            "web_app": {"url": settings_web_url()},
        }])
    if STATUS_WEB_URL:
        rows.append([{"text": "🌐 Открыть сайт", "url": available_page_url()}])
    rows.append([{
        "text": "Сбои мониторинга: " + ("включены" if monitoring_errors_enabled else "выключены"),
        "callback_data": "monitoring-errors:" + ("off" if monitoring_errors_enabled else "on"),
    }])
    if subscriptions:
        rows.append([{"text": "Отписаться от всех экскурсий", "callback_data": "p:none"}])
    rows.append([{"text": "Готово", "callback_data": "close"}])
    return {"inline_keyboard": rows}


def subscription_panel_text(
    subscriptions: set[str],
    monitoring_errors_enabled: bool = False,
    availability_notification_mode: str = "all_changes",
    notify_on_closed_availability: bool = True,
) -> str:
    entries = catalog_excursion_entries()
    subscriptions = set(subscriptions)
    valid_subscriptions = {
        subscription_key(entry["key"], mode)
        for entry in entries
        if not entry["city_suspended"]
        for mode in entry["reservation_urls"]
    }
    active_subscriptions = subscriptions & valid_subscriptions
    paused_subscriptions = subscriptions - valid_subscriptions
    selected_entries = {
        entry["key"]
        for entry in entries
        if any(
            subscription_key(entry["key"], mode) in active_subscriptions
            for mode in entry["reservation_urls"]
        )
    }
    selected_cities = {
        entry["city_code"]
        for entry in entries
        if entry["key"] in selected_entries
    }
    if active_subscriptions:
        active_summary = (
            f"Действующие подписки: <b>{len(selected_entries)} экскурсий · "
            f"{len(selected_cities)} городов · {len(active_subscriptions)} типов записи</b>"
        )
    else:
        active_summary = "Действующие подписки: нет"
    entries_by_key = {entry["key"]: entry for entry in entries}
    paused_by_key: dict[str, set[str]] = {}
    for selection in paused_subscriptions:
        excursion_key, separator, mode = selection.rpartition("|")
        if separator and mode in ("group", "individual"):
            paused_by_key.setdefault(excursion_key, set()).add(mode)
    paused_lines = []
    for excursion_key, modes in sorted(paused_by_key.items()):
        entry = entries_by_key.get(excursion_key)
        name = entry["name"] if entry else excursion_key
        if entry and entry["city_name"]:
            name = f"{name} · {entry['city_name']}"
        mode_labels = [
            label for mode, label in (("group", "Группы"), ("individual", "Индивидуально"))
            if mode in modes
        ]
        paused_lines.append(f"• {html.escape(name)}: {', '.join(mode_labels)}")
    paused_summary = (
        "Приостановленные подписки:\n" + "\n".join(paused_lines)
        if paused_lines else "Приостановленные подписки: нет"
    )
    summary = f"{active_summary}\n{paused_summary}"
    if not subscriptions:
        summary = "Оповещения выключены\n" + summary
    instructions = (
        "Нажмите «Настроить уведомления», чтобы выбрать город, экскурсии и тип записи. "
        "Подписки на разные города сохраняются одновременно."
        if STATUS_WEB_URL
        else "Настройка мини-приложения появится после задания STATUS_WEB_URL."
    )
    error_notifications = "включены" if monitoring_errors_enabled else "выключены"
    availability_mode_label = (
        "Только когда появляются места"
        if availability_notification_mode == "increases_only"
        else "Все изменения"
    )
    closed_notification_label = "включены" if notify_on_closed_availability else "выключены"
    return (
        f"<b>Настройки уведомлений</b>\n{summary}\n"
        f"Режим личных уведомлений: <b>{availability_mode_label}</b>\n"
        f"Уведомления о закрытии сеансов: <b>{closed_notification_label}</b>\n"
        f"Оповещения о сбоях мониторинга: <b>{error_notifications}</b>\n\n{instructions}"
        "\n\nДанные и конфиденциальность: /privacy. Удалить данные бота: /delete_me."
    )


def show_subscription_panel(chat_id: int, subscriptions: set[str]) -> None:
    monitoring_errors_enabled = storage.get_monitoring_error_notifications(DATABASE_FILE, chat_id)
    _, _, _, availability_notification_mode, notify_on_closed = storage.get_user_settings_snapshot(
        DATABASE_FILE, chat_id
    )
    send_message(
        chat_id,
        subscription_panel_text(
            subscriptions,
            monitoring_errors_enabled,
            availability_notification_mode,
            notify_on_closed,
        ),
        parse_mode="HTML",
        reply_markup=subscription_keyboard(subscriptions, monitoring_errors_enabled),
    )


ADMIN_SUBSCRIPTIONS_PAGE_SIZE = 6


def admin_number(value: int) -> str:
    return f"{value:,}".replace(",", " ")


def admin_duration(seconds: float | None) -> str:
    if seconds is None:
        return "нет данных"
    seconds = max(0, seconds)
    milliseconds = round(seconds * 1000)
    if milliseconds == 0:
        return "0 с"
    if milliseconds < 1000:
        return f"{milliseconds} мс"
    if round(seconds, 2) < 60:
        value = f"{seconds:.2f}".rstrip("0").rstrip(".").replace(".", ",")
        return f"{value} с"
    total_seconds = int(seconds + 0.5)
    for unit_seconds, unit, remainder_seconds, remainder_unit in (
        (86400, "д", 3600, "ч"),
        (3600, "ч", 60, "мин"),
        (60, "мин", 1, "с"),
    ):
        if total_seconds >= unit_seconds:
            value, remainder = divmod(total_seconds, unit_seconds)
            remainder //= remainder_seconds
            return f"{value} {unit}" + (f" {remainder} {remainder_unit}" if remainder else "")


def admin_timestamp(epoch: float | None) -> str:
    return datetime.fromtimestamp(epoch, MOSCOW).strftime("%d.%m %H:%M:%S МСК") if epoch else "ещё не было"


def admin_scheduler_state(scheduler: dict, now: float) -> str:
    label = {
        "starting": "запускается", "running": "работает", "idle": "ожидает задач",
        "restarting": "перезапускается",
    }.get(scheduler["state"], scheduler["state"])
    if not scheduler["heartbeat_epoch"]:
        label += " · нет сигнала активности"
    elif now - scheduler["heartbeat_epoch"] > 10:
        label += " · сигнал активности устарел"
    return html.escape(label)


def admin_subscription_statistics() -> tuple[dict, list[dict]]:
    entries = catalog_excursion_entries()
    valid_subscriptions = {
        subscription_key(entry['key'], mode)
        for entry in entries
        if not entry['city_suspended']
        for mode in entry['reservation_urls']
    }
    stats = storage.get_subscription_statistics(DATABASE_FILE, valid_subscriptions)
    by_city = {}
    for entry in entries:
        group_count = stats["by_excursion_mode"].get((entry["key"], "group"), 0)
        individual_count = stats["by_excursion_mode"].get((entry["key"], "individual"), 0)
        if not group_count and not individual_count:
            continue
        city = by_city.setdefault(entry["city_code"], {
            "name": entry["city_name"],
            "excursions": set(),
            "group": 0,
            "individual": 0,
        })
        city["excursions"].add(entry["key"])
        city["group"] += group_count
        city["individual"] += individual_count
    return stats, sorted(by_city.values(), key=lambda item: item["name"].casefold())


def admin_freshness_text(coverage: dict) -> str:
    total = coverage['total_routes']
    if not total:
        return "Страниц для проверки нет."
    fresh = total - coverage['problem_routes']
    percent = f"{100 * fresh / total:.1f}".rstrip("0").rstrip(".").replace(".", ",")
    return (
        f"Свежих страниц: <b>{admin_number(fresh)} из {admin_number(total)}</b> "
        f"({percent}%)\n"
        f"Требуют внимания: <b>{admin_number(coverage['problem_routes'])}</b>"
    )


def admin_notification_queue_text(progress: dict) -> str:
    metrics = progress['notification_queue']
    if not metrics['pending']:
        return "Очередь отправки пуста."
    return (
        f"В очереди и отправке: <b>{admin_number(metrics['pending'])}</b>\n"
        f"Возраст старейшего задания: <b>{admin_duration(metrics['oldest_pending_age_seconds'])}</b>"
    )


def admin_diagnostics_text(now: float, scheduler: dict, progress: dict) -> str:
    performance = ROUTE_PERFORMANCE.snapshot()
    heartbeat_age = max(0, int(now - scheduler['heartbeat_epoch'])) if scheduler['heartbeat_epoch'] else None
    heartbeat_text = admin_duration(heartbeat_age) + ' назад' if heartbeat_age is not None else 'ещё не было'
    queue_text = admin_notification_queue_text(progress)
    queue_text += f"\nПоследняя отправка: {admin_timestamp(progress['last_delivery_epoch'])}"
    telegram_states = {
        "running": "работает", "starting": "запускается", "paused": "пауза", "auth_error": "ошибка авторизации",
    }
    delivery = progress['telegram_delivery']
    poll = progress['telegram_poll']
    queue_text += "\nОтправка Telegram: " + html.escape(telegram_states.get(delivery['state'], delivery['state']))
    queue_text += "\nОпрос Telegram: " + html.escape(telegram_states.get(poll['state'], poll['state']))
    if not poll['ok']:
        queue_text += " · нет актуального подтверждения работы"
    sections = [
        f"⚙️ <b>Диагностика</b>\nОбновлено: {admin_timestamp(now)}",
        "<b>Планировщик проверок</b>\n"
        f"Состояние: <b>{admin_scheduler_state(scheduler, now)}</b>\n"
        f"Сигнал активности: {heartbeat_text}\n"
        f"Последняя завершённая проверка: {admin_timestamp(progress['last_completed_check_epoch'])}\n"
        f"Работает с: {admin_timestamp(SERVICE_STARTED)} ({admin_duration(now - SERVICE_STARTED)})\n"
        f"Проверок успешно: <b>{admin_number(scheduler['successful_checks'])}</b> · "
        f"ошибок: <b>{admin_number(scheduler['failed_checks'])}</b>\n"
        f"Перезапусков планировщика: <b>{admin_number(scheduler['restart_count'])}</b>",
        "<b>Свежесть проверок</b>\n" + admin_freshness_text(progress['coverage']) + "\n"
        f"Просроченных заданий проверки: {admin_number(progress['overdue_queued_routes'])}\n"
        f"Страниц на паузе после ошибок: {admin_number(progress['routes_in_retry_pause'])}",
        "📨 <b>Очередь уведомлений</b>\n" + queue_text,
        "<b>Задержки и счётчики</b>\n"
        f"Счётчики — с запуска: {admin_timestamp(performance['started_at'])}.\n"
        f"Задержки — по последним замерам: до {admin_number(PERFORMANCE_SAMPLE_LIMIT)} на показатель и режим.\n"
        "p95: 95% замеров не дольше указанного времени.",
    ]
    for mode, title in (("ordinary", "Обычный"), ("fast", "Ускоренный")):
        metrics = performance['modes'][mode]
        lines = [f"<b>{title}</b>"]
        for metric, label in (
            ('queue_wait', 'Ожидание проверки'), ('museum_response', 'Ответ музея'),
            ('delivery', 'От создания задания до отправки'),
        ):
            sample = metrics['durations'][metric]
            if sample is not None:
                lines.append(
                    f"{label}: медиана <b>{admin_duration(sample['median'])}</b> · "
                    f"p95 {admin_duration(sample['p95'])} · замеров: {admin_number(sample['samples'])}"
                )
        if len(lines) == 1:
            lines.append("Измерений пока нет.")
        counters = metrics['counters']
        if any(counters.values()):
            lines.extend([
                f"Запросов к музею: {admin_number(counters.get('museum_attempts', 0))} · "
                f"повторов: {admin_number(counters.get('museum_retries', 0))}",
                f"Музей 429/5xx: {admin_number(counters.get('museum_429', 0))}/"
                f"{admin_number(counters.get('museum_5xx', 0))} · "
                f"Telegram 429/5xx: {admin_number(counters.get('telegram_429', 0))}/"
                f"{admin_number(counters.get('telegram_5xx', 0))}",
                f"Отменено заданий: {admin_number(counters.get('cancelled', 0))}\n"
                f"Повторных обработок уведомлений: {admin_number(counters.get('telegram_retries', 0))}",
            ])
        sections.append("\n".join(lines))
    if scheduler['last_error']:
        error = scheduler['last_error']
        sections.append(
            "Последняя ошибка планировщика: " + html.escape(error[:300]) + ("…" if len(error) > 300 else "")
        )
    return "\n\n".join(sections)


def admin_panel_keyboard(section: str, page: int = 0, page_count: int = 1) -> dict:
    tabs = (("overview", "📊 Сводка"), ("subscriptions", "👥 Подписки"), ("diagnostics", "⚙️ Диагностика"))
    rows = [[
        {"text": title, "callback_data": f"admin:view:{name}:0"}
        for name, title in tabs
        if name != section
    ]]
    if section == 'subscriptions' and page_count > 1:
        navigation = []
        if page:
            navigation.append({"text": "← Назад", "callback_data": f"admin:view:subscriptions:{page - 1}"})
        if page + 1 < page_count:
            navigation.append({"text": "Далее →", "callback_data": f"admin:view:subscriptions:{page + 1}"})
        rows.append(navigation)
    rows.extend([
        [{"text": "🔄 Обновить", "callback_data": f"admin:view:{section}:{page}"}],
        [{"text": "💾 Резервная копия", "callback_data": "admin:backup"}],
    ])
    return {"inline_keyboard": rows}


def admin_panel(section: str = 'overview', page: int = 0) -> tuple[str, dict]:
    now = time.time()
    if section == 'diagnostics':
        text = admin_diagnostics_text(now, scheduler_snapshot(), service_progress(now=now))
        return text, admin_panel_keyboard(section)
    stats, cities = admin_subscription_statistics()
    if section == 'subscriptions':
        page_count = max(1, math.ceil(len(cities) / ADMIN_SUBSCRIPTIONS_PAGE_SIZE))
        page = max(0, min(page, page_count - 1))
        sections = [
            f"👥 <b>Подписки</b>\nОбновлено: {admin_timestamp(now)}",
            f"Пользователей с действующими подписками: <b>{admin_number(stats['active_users'])}</b>\n"
            f"Действующих подписок: <b>{admin_number(stats['subscription_count'])}</b>\n"
            f"Приостановленных выборов: <b>{admin_number(stats['paused_subscription_count'])}</b> · "
            f"пользователей: <b>{admin_number(stats['paused_users'])}</b>\n"
            f"Всего пользователей с сохранённым выбором: <b>{admin_number(stats['selected_users'])}</b>",
            f"🏙 Городов с действующими подписками: <b>{admin_number(len(cities))}</b>",
        ]
        for city in cities[page * ADMIN_SUBSCRIPTIONS_PAGE_SIZE:(page + 1) * ADMIN_SUBSCRIPTIONS_PAGE_SIZE]:
            sections.append(
                f"<b>{html.escape(city['name'])}</b>\n"
                f"Экскурсий с подписками: {admin_number(len(city['excursions']))}\n"
                f"Подписок на группы: <b>{admin_number(city['group'])}</b>\n"
                f"Подписок на индивидуальную запись: <b>{admin_number(city['individual'])}</b>"
            )
        if not cities:
            sections.append("Действующих подписок пока нет.")
        if page_count > 1:
            sections.append(f"Страница {page + 1} из {page_count}")
        sections.append("Канал изменений доступности: " + (
            html.escape(TELEGRAM_ADMIN_CHANNEL_ID) if TELEGRAM_ADMIN_CHANNEL_ID else "не настроен"
        ))
        return "\n\n".join(sections), admin_panel_keyboard(section, page, page_count)
    scheduler = scheduler_snapshot()
    progress = service_progress(now=now)
    sections = [
        f"📊 <b>Статистика</b>\nОбновлено: {admin_timestamp(now)}",
        "👥 <b>Подписки</b>\n"
        f"С действующими подписками: <b>{admin_number(stats['active_users'])}</b> чел.\n"
        f"Подписок: <b>{admin_number(stats['subscription_count'])}</b> · "
        f"городов: <b>{admin_number(len(cities))}</b> · "
        f"экскурсий: <b>{admin_number(sum(len(city['excursions']) for city in cities))}</b>",
        "⚙️ <b>Мониторинг</b>\n"
        f"Планировщик: <b>{admin_scheduler_state(scheduler, now)}</b>\n"
        + admin_freshness_text(progress['coverage']) + "\n"
        f"Последняя завершённая проверка: {admin_timestamp(progress['last_completed_check_epoch'])}",
        "📨 <b>Очередь уведомлений</b>\n" + admin_notification_queue_text(progress),
    ]
    if stats['paused_subscription_count']:
        sections[1] += f"\nПриостановленных выборов: {admin_number(stats['paused_subscription_count'])}"
    return "\n\n".join(sections), admin_panel_keyboard('overview')


def show_admin_panel(chat_id: int) -> None:
    text, keyboard = admin_panel()
    send_message(
        chat_id,
        text,
        parse_mode="HTML",
        reply_markup=keyboard,
    )


def send_admin_database_backup(chat_id: str) -> None:
    try:
        filename = f"bot-{datetime.now(MOSCOW):%Y%m%dT%H%M%S}-MSK.sqlite3"
        with tempfile.TemporaryDirectory(prefix="telegram-backup-") as temporary_directory:
            backup_path = Path(temporary_directory) / filename
            storage.backup_database(DATABASE_FILE, backup_path)
            size_bytes = backup_path.stat().st_size
            if size_bytes > TELEGRAM_MAX_DOCUMENT_BYTES:
                size_megabytes = size_bytes / 1_000_000
                send_message(
                    chat_id,
                    f"Копия весит {size_megabytes:.1f} МБ и превышает лимит Telegram 50 МБ. "
                    "Создайте её командой bash deploy/manage.sh backup /каталог-на-VPS.",
                )
                return
            telegram_send_document(chat_id, backup_path, "Резервная копия SQLite.")
        print(f"Резервная копия SQLite отправлена администратору {chat_id}.", flush=True)
    except Exception as error:
        print(
            f"Не удалось создать или отправить резервную копию администратору {chat_id}: {error}",
            flush=True,
        )
        try:
            send_message(
                chat_id,
                "Не удалось создать или отправить резервную копию SQLite. Подробности — в журнале бота.",
            )
        except Exception as notification_error:
            print(
                f"Не удалось сообщить администратору {chat_id} об ошибке резервной копии: "
                f"{notification_error}",
                flush=True,
            )
    finally:
        ADMIN_BACKUP_LOCK.release()


def start_admin_database_backup(chat_id: str) -> bool:
    if not ADMIN_BACKUP_LOCK.acquire(blocking=False):
        return False
    try:
        threading.Thread(
            target=send_admin_database_backup,
            args=(chat_id,),
            name="telegram-admin-backup",
            daemon=True,
        ).start()
    except Exception:
        ADMIN_BACKUP_LOCK.release()
        raise
    return True


def edit_subscription_panel(chat_id: int, message_id: int, subscriptions: set[str]) -> None:
    monitoring_errors_enabled = storage.get_monitoring_error_notifications(DATABASE_FILE, chat_id)
    _, _, _, availability_notification_mode, notify_on_closed = storage.get_user_settings_snapshot(
        DATABASE_FILE, chat_id
    )
    telegram("editMessageText", {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": subscription_panel_text(
            subscriptions,
            monitoring_errors_enabled,
            availability_notification_mode,
            notify_on_closed,
        ),
        "parse_mode": "HTML",
        "reply_markup": subscription_keyboard(subscriptions, monitoring_errors_enabled),
    })


def handle_callback(state: dict, callback: dict, update_id: int | None = None) -> bool:
    message = callback.get("message", {})
    chat_id = str(message.get("chat", {}).get("id", ""))
    if not chat_id or message.get("chat", {}).get("type") != "private":
        telegram("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Откройте настройки в личном чате с ботом."})
        return

    data = callback.get("data", "")
    if data.startswith("digest:"):
        requester_id = str(callback.get('from', {}).get('id', ''))
        message_id = message.get('message_id')
        parts = data.split(':')
        if (
            len(parts) != 3
            or requester_id != chat_id
            or isinstance(message_id, bool)
            or not isinstance(message_id, int)
        ):
            telegram('answerCallbackQuery', {
                'callback_query_id': callback['id'],
                'text': 'Навигация доступна только получателю уведомления.',
            })
            return
        digest_id = parts[1]
        try:
            requested_page = int(parts[2])
        except ValueError:
            requested_page = -1
        digest_page = storage.get_notification_digest_page(
            DATABASE_FILE, digest_id, chat_id, message_id
        )
        if digest_page is None or not 0 <= requested_page < len(digest_page['pages']):
            telegram('answerCallbackQuery', {
                'callback_query_id': callback['id'],
                'text': 'Страницы этого уведомления недоступны.',
            })
            return
        if not storage.set_notification_digest_page(
            DATABASE_FILE, digest_id, chat_id, message_id, requested_page
        ):
            telegram('answerCallbackQuery', {
                'callback_query_id': callback['id'],
                'text': 'Не удалось открыть страницу уведомления.',
            })
            return
        telegram('answerCallbackQuery', {'callback_query_id': callback['id']})
        telegram('editMessageText', {
            'chat_id': chat_id,
            'message_id': message_id,
            'rich_message': {'html': digest_page['pages'][requested_page]},
            'reply_markup': digest_pagination_keyboard(
                digest_id, requested_page, len(digest_page['pages'])
            ) or {'inline_keyboard': []},
        })
        return

    if data.startswith("admin:"):
        requester_id = str(callback.get("from", {}).get("id", ""))
        if requester_id not in ADMIN_IDS or chat_id != requester_id:
            telegram("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Нет доступа."})
            return
        if data == "admin:backup":
            try:
                started = start_admin_database_backup(chat_id)
            except Exception as error:
                print(f"Не удалось запустить резервное копирование SQLite: {error}", flush=True)
                telegram("answerCallbackQuery", {
                    "callback_query_id": callback["id"],
                    "text": "Не удалось запустить создание копии.",
                })
                return
            telegram("answerCallbackQuery", {
                "callback_query_id": callback["id"],
                "text": "Создаю копию, отправлю её сюда." if started else "Резервная копия уже создаётся.",
            })
            return
        section, page = 'overview', 0
        if data.startswith('admin:view:'):
            parts = data.split(':')
            if (
                len(parts) != 4
                or parts[2] not in ('overview', 'subscriptions', 'diagnostics')
                or not re.fullmatch(r'[0-9]{1,6}', parts[3])
            ):
                telegram('answerCallbackQuery', {
                    'callback_query_id': callback['id'], 'text': 'Раздел недоступен. Откройте /admin.',
                })
                return
            section, page = parts[2], int(parts[3])
        elif data not in ('admin:refresh', 'admin:all_on', 'admin:all_off'):
            telegram('answerCallbackQuery', {
                'callback_query_id': callback['id'], 'text': 'Раздел недоступен. Откройте /admin.',
            })
            return
        if data in ("admin:all_on", "admin:all_off"):
            telegram("answerCallbackQuery", {
                "callback_query_id": callback["id"],
                "text": "Общие изменения теперь публикуются в канале.",
            })
        else:
            telegram("answerCallbackQuery", {"callback_query_id": callback["id"]})
        text, keyboard = admin_panel(section, page)
        try:
            telegram("editMessageText", {
                "chat_id": chat_id,
                "message_id": message["message_id"],
                "text": text,
                "parse_mode": "HTML",
                "reply_markup": keyboard,
            })
        except TelegramAPIError as error:
            if error.error_code != 400 or 'message is not modified' not in error.description.lower():
                raise
        return

    if data.startswith("monitoring-errors:"):
        storage.ensure_user(DATABASE_FILE, chat_id)
        requested_state = data.partition(":")[2]
        enabled = (
            requested_state == "on"
            if requested_state in ("on", "off")
            else not storage.get_monitoring_error_notifications(DATABASE_FILE, chat_id)
        )
        storage.set_monitoring_error_notifications(DATABASE_FILE, chat_id, enabled)
        telegram("answerCallbackQuery", {
            "callback_query_id": callback["id"],
            "text": "Оповещения о сбоях включены." if enabled else "Оповещения о сбоях выключены.",
        })
        edit_subscription_panel(
            chat_id,
            message["message_id"],
            storage.get_subscriptions(DATABASE_FILE, chat_id),
        )
        return
    if data == "close":
        telegram("answerCallbackQuery", {"callback_query_id": callback["id"]})
        telegram("editMessageText", {
            "chat_id": chat_id,
            "message_id": message["message_id"],
            "text": "Настройки сохранены. Изменить их можно командой /settings.",
        })
        return
    if data in ("p:all", "p:group", "p:individual") or data.startswith("t:"):
        telegram("answerCallbackQuery", {
            "callback_query_id": callback["id"],
            "text": "Настройки обновились. Откройте /settings заново.",
            "show_alert": True,
        })
        return

    if data == "p:none":
        if update_id is not None:
            if not storage.process_user_update(DATABASE_FILE, update_id, chat_id, 'stop'):
                return True
            subscriptions = set()
        else:
            storage.ensure_user(DATABASE_FILE, chat_id)
            subscriptions = storage.set_subscriptions(DATABASE_FILE, chat_id, set())
    else:
        telegram("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Неизвестная команда."})
        return

    telegram("answerCallbackQuery", {"callback_query_id": callback["id"]})
    edit_subscription_panel(chat_id, message["message_id"], subscriptions)
    return update_id is not None


class ReservationFormParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.forms: list[dict[str, str | None]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.casefold() == "reservation-form":
            self.forms.append({name.casefold(): value for name, value in attrs})


def parse_reservation_forms(page_html: str) -> list[dict[str, str | None]]:
    parser = ReservationFormParser()
    parser.feed(page_html)
    parser.close()
    return parser.forms


def valid_excursion_payload(value: str | None) -> bool:
    if not value:
        return False
    try:
        excursion = json.loads(html.unescape(value))
    except (json.JSONDecodeError, TypeError):
        return False
    return isinstance(excursion, dict) and excursion.get("id") is not None and isinstance(excursion.get("name"), str)


def parse_schedule(schedule: object) -> tuple[str, list[dict], str]:
    if not isinstance(schedule, list):
        return "unknown", [], "Структура расписания должна быть списком месяцев"
    slots_by_key = {}
    for month in schedule:
        if not isinstance(month, dict) or not isinstance(month.get("weeks"), list):
            return "unknown", [], "В расписании отсутствует список недель"
        for week in month["weeks"]:
            if not isinstance(week, dict) or not isinstance(week.get("days"), list):
                return "unknown", [], "В неделе отсутствует список дней"
            for day in week["days"]:
                if not isinstance(day, dict) or not isinstance(day.get("times"), list):
                    return "unknown", [], "В дне отсутствует список сеансов"
                for slot in day["times"]:
                    if not isinstance(slot, dict) or "seats" not in slot:
                        return "unknown", [], "В сеансе отсутствует количество мест"
                    seats = slot["seats"]
                    if isinstance(seats, bool) or not isinstance(seats, int) or seats < 0:
                        return "unknown", [], "Некорректное количество мест в расписании"
                    enabled_calendar = all(
                        level.get("disabledAll") is not True
                        for level in (month, week, day)
                    )
                    if seats == 0 or slot.get("disabledSeats") is True or not enabled_calendar:
                        continue
                    if "dateTS" not in slot or not isinstance(slot.get("time"), str):
                        return "unknown", [], "В доступном сеансе отсутствует дата или время"
                    if isinstance(slot["dateTS"], bool):
                        return "unknown", [], "Некорректная дата сеанса в расписании"
                    try:
                        date = datetime.fromtimestamp(float(slot["dateTS"]), MOSCOW)
                    except (OSError, OverflowError, TypeError, ValueError):
                        return "unknown", [], "Некорректная дата сеанса в расписании"
                    session_time = slot["time"].strip()
                    if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", session_time):
                        return "unknown", [], "Некорректное время сеанса в расписании"
                    session_datetime = datetime.combine(
                        date.date(), datetime.strptime(session_time, "%H:%M").time()
                    )
                    parsed_slot = {
                        "date": date.strftime("%d.%m.%Y"),
                        "time": session_time,
                        "seats": seats,
                    }
                    slots_by_key[(session_datetime, session_time)] = parsed_slot
    slots = [slots_by_key[key] for key in sorted(slots_by_key)]
    if slots:
        return "available", slots, ""
    return "none", [], "Нет доступного времени"


def fetch_page(item: tuple[tuple[str, str], str]) -> tuple[tuple[str, str], dict]:
    key, url = item
    name, mode = key
    request = urllib.request.Request(
        url,
        headers={"User-Agent": "Mozilla/5.0 (compatible; MuseumExcursionWatcher/1.0)"},
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            raw = response.read().decode(response.headers.get_content_charset() or "utf-8", errors="replace")
        forms = parse_reservation_forms(raw)
        form = next((attrs for attrs in forms if ":schedule" in attrs), forms[0] if forms else {})
        if ":schedule" in form:
            try:
                schedule = json.loads(html.unescape(form[":schedule"] or ""))
            except json.JSONDecodeError as error:
                return key, {"state": "error", "detail": f"Некорректный JSON расписания: {error}"}
            state, slots, detail = parse_schedule(schedule)
            return key, {"state": state, "slots": slots, "detail": detail}

        if form and valid_excursion_payload(form.get(":excursion")):
            return key, {"state": "none", "detail": "Страница не передала расписание"}

        plain = html.unescape(re.sub(r"<[^>]+>", " ", raw))
        plain = re.sub(r"\s+", " ", plain).strip()
        normalized_plain = "".join(plain.casefold().split())
        normalized_no_slots = "".join(NO_SLOTS.casefold().split())
        if normalized_no_slots in normalized_plain:
            return key, {"state": "none", "detail": "Нет доступного времени"}

        if form:
            return key, {"state": "unknown", "detail": "Форма записи не содержит подтверждённых данных экскурсии или расписания"}
        if response.getcode() == 200 and "museum.cbr.ru" in response.url:
            return key, {"state": "unknown", "detail": "Формат статуса пока не распознан"}
        return key, {"state": "error", "detail": f"Неожиданный ответ HTTP {response.getcode()}"}
    except (
        urllib.error.HTTPError,
        OSError,
        urllib.error.URLError,
        TimeoutError,
        json.JSONDecodeError,
        KeyError,
        TypeError,
        ValueError,
    ) as error:
        result = {"state": "error", "detail": f"Ошибка запроса: {error}"}
        if isinstance(error, urllib.error.HTTPError):
            result["http_status"] = error.code
            try:
                value = error.headers.get('Retry-After', '0')
                try:
                    result['retry_after'] = max(0, float(value))
                except ValueError:
                    result['retry_after'] = max(0, parsedate_to_datetime(value).timestamp() - time.time())
                if not math.isfinite(result['retry_after']):
                    result['retry_after'] = 0
            except (TypeError, ValueError, OverflowError):
                result["retry_after"] = 0
            finally:
                error.close()
        return key, result


def status_cell_parts(result: dict | None, url: str) -> tuple[str, list[str]]:
    if not result:
        return "⏳ Проверяется", []
    result = route_status_view(result, url)
    if result["stale"]:
        return "⚠️ Данные устарели — нужна повторная проверка", []
    if result["state"] == "available":
        slots = [
            f'<a href="{html.escape(url, quote=True)}">'
            f'{html.escape(weekday_date_label(slot["date"]))} · {html.escape(slot["time"])} · '
            f'{slot["seats"]} {seat_word(slot["seats"])}</a>'
            for slot in result.get("slots", [])
        ]
        return "🟢 Есть места", slots
    if result["state"] == "none":
        return "🔴 Мест нет", []
    if result["state"] == "error":
        return "⚠️ Ошибка проверки", []
    return "❔ Не распознано", []


def status_cell(result: dict | None, url: str) -> str:
    status, slots = status_cell_parts(result, url)
    return "<br>".join([status, *slots]) if slots else status


def seat_word(count: int) -> str:
    last_two = count % 100
    last = count % 10
    if 11 <= last_two <= 14:
        return "мест"
    if last == 1:
        return "место"
    if 2 <= last <= 4:
        return "места"
    return "мест"


def weekday_date_label(date_text: str) -> str:
    weekdays = ("Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс")
    try:
        date = datetime.strptime(date_text, "%d.%m.%Y")
    except (TypeError, ValueError):
        return date_text
    return f"{weekdays[date.weekday()]}, {date_text}"


def status_timestamp_epoch(value: object) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        pass
    try:
        parsed = datetime.fromisoformat(str(value))
    except ValueError:
        try:
            parsed = datetime.strptime(str(value), "%d.%m.%Y %H:%M:%S").replace(tzinfo=MOSCOW)
        except ValueError:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=MOSCOW)
    return parsed.timestamp()


def configured_site_interval(now: datetime | None = None) -> int:
    now = datetime.now(MOSCOW) if now is None else now
    if SITE_NIGHT_REFRESH_SECONDS and is_night_time(now):
        return SITE_NIGHT_REFRESH_SECONDS
    return SITE_REFRESH_SECONDS


def route_refresh_interval(url: str, now: float) -> int:
    with SITE_CHECK_LOCK:
        fast = url in SITE_FAST_URLS
    if fast:
        return SITE_FAST_REFRESH_SECONDS
    return configured_site_interval(datetime.fromtimestamp(now, MOSCOW))


def route_status_view(
    result: dict,
    booking_url: str = "",
    now: float | None = None,
) -> dict:
    now = time.time() if now is None else now
    attempt_epoch = result.get("last_attempt_epoch", result.get("checked_epoch"))
    attempt_epoch = status_timestamp_epoch(attempt_epoch)
    if attempt_epoch is None:
        attempt_epoch = status_timestamp_epoch(result.get("last_attempt_at", result.get("checked_at")))
    success_epoch = result.get("last_success_epoch")
    if success_epoch is None and result.get("state") in ("available", "none"):
        success_epoch = result.get("checked_epoch")
    success_epoch = status_timestamp_epoch(success_epoch)
    if success_epoch is None and result.get("state") in ("available", "none"):
        success_epoch = status_timestamp_epoch(result.get("last_success_at", result.get("checked_at")))
    stale_after_seconds = (
        max(120, 2 * route_refresh_interval(booking_url, now))
        if booking_url
        else STATUS_STALE_SECONDS
    )
    is_stale = success_epoch is not None and now - success_epoch > stale_after_seconds
    last_availability = result.get("last_availability")
    if last_availability is None and result.get("state") in ("available", "none"):
        last_availability = {"state": result["state"], "slots": result.get("slots", [])}
    slots = result.get("slots", [])
    if result.get('state') == 'available' and not slots:
        is_stale = True
    return {
        "state": result.get("state", "pending" if attempt_epoch is None else "unknown"),
        "slots": [] if is_stale else slots,
        "booking_url": booking_url,
        "last_attempt_at": result.get("last_attempt_at", result.get("checked_at", "")),
        "last_attempt_epoch": attempt_epoch,
        "actual_interval_seconds": result.get("actual_interval_seconds"),
        "expected_interval_seconds": result.get("expected_interval_seconds"),
        "last_success_at": result.get("last_success_at") or (
            result.get("checked_at", "") if success_epoch is not None else ""
        ),
        "last_success_epoch": success_epoch,
        "fresh_until_epoch": success_epoch + stale_after_seconds if success_epoch is not None else None,
        "last_availability": last_availability,
        "error": result.get("error", result.get("detail", "")),
        "stale": is_stale,
    }


def city_coverage(statuses: dict, status_keys: set[str], views: dict | None = None) -> dict:
    checked = []
    successful = []
    problems = 0
    routes_by_status = catalog_index(CATALOG)['by_status']
    for key in status_keys:
        result = statuses.get(key, {})
        route = routes_by_status.get(key, {})
        view = views[key] if views is not None else route_status_view(result, route.get('url', ''))
        if view["last_attempt_epoch"] is not None:
            checked.append(view["last_attempt_epoch"])
        if view["last_success_epoch"] is not None:
            successful.append(view["last_success_epoch"])
        if not view["last_attempt_epoch"] or view["state"] in ("error", "unknown") or view["stale"]:
            problems += 1
    oldest = min(checked) if checked else None
    newest = max(checked) if checked else None
    time_range = "Проверка ещё не выполнялась"
    last_checked_at = time_range
    last_successful_at = "Нет данных"
    if oldest is not None and newest is not None:
        oldest_at = datetime.fromtimestamp(oldest, MOSCOW)
        newest_at = datetime.fromtimestamp(newest, MOSCOW)
        time_range = f"{oldest_at:%d.%m %H:%M}–{newest_at:%d.%m %H:%M} МСК"
        last_checked_at = f"{newest_at:%d.%m.%Y %H:%M} МСК"
    if successful:
        last_successful = datetime.fromtimestamp(max(successful), MOSCOW)
        last_successful_at = f"{last_successful:%d.%m.%Y %H:%M} МСК"
    return {
        "checked_routes": len(checked),
        "total_routes": len(status_keys),
        "problem_routes": problems,
        "time_range": time_range,
        "last_checked_at": last_checked_at,
        "last_successful_at": last_successful_at,
    }


def status_checked_label(statuses: dict, subscriptions: set[str] | None) -> str:
    status_keys = {
        site_status_key(url, mode)
        for entry in selected_catalog_entries(subscriptions)
        if not entry['city_suspended']
        for mode, url in entry["reservation_urls"].items()
        if subscriptions is None or subscription_key(entry["key"], mode) in subscriptions
    }
    coverage = city_coverage(statuses, status_keys)
    if coverage["last_successful_at"] == "Нет данных":
        return "Успешных проверок ещё не было"
    return f"Проверено {coverage['last_successful_at']}"


def ordered_status_entries(
    subscriptions: set[str] | None,
    changed_subscriptions: set[str] | None,
) -> list[dict]:
    entries = selected_catalog_entries(subscriptions)
    if not changed_subscriptions:
        return entries
    city_order = {}
    for entry in entries:
        city_order.setdefault(entry["city_code"], len(city_order))
    return sorted(
        entries,
        key=lambda entry: (
            city_order[entry["city_code"]],
            not any(
                subscription_key(entry["key"], mode) in changed_subscriptions
                for mode in entry["reservation_urls"]
            ),
        ),
    )


def _status_table(
    statuses: dict,
    subscriptions: set[str] | None = None,
    changed_subscriptions: set[str] | None = None,
) -> str:
    checked_label = html.escape(status_checked_label(statuses, subscriptions))
    entries = ordered_status_entries(subscriptions, changed_subscriptions)
    rows = [
        "<h2>Экскурсии</h2>",
        f"<p>{checked_label}</p>",
        "<table bordered striped compact>",
        "<tr><th>Экскурсия</th><th>Группы</th><th>Индивидуально</th></tr>",
    ]
    last_city_code = None
    for entry in entries:
        group_key = subscription_key(entry["key"], "group")
        individual_key = subscription_key(entry["key"], "individual")
        show_group = "group" in entry["reservation_urls"] and (
            subscriptions is None or group_key in subscriptions
        )
        show_individual = "individual" in entry["reservation_urls"] and (
            subscriptions is None or individual_key in subscriptions
        )
        paused_group = (
            subscriptions is not None
            and group_key in subscriptions
            and "group" not in entry["reservation_urls"]
        )
        paused_individual = (
            subscriptions is not None
            and individual_key in subscriptions
            and "individual" not in entry["reservation_urls"]
        )
        if not show_group and not show_individual and not paused_group and not paused_individual:
            continue
        if entry["city_code"] != last_city_code:
            rows.append(
                f"<tr><th colspan=\"3\">{html.escape(entry['city_name'])}</th></tr>"
            )
            last_city_code = entry["city_code"]
        description_url = entry["description_url"]
        title = html.escape(entry["name"])
        if description_url:
            title = f'<a href="{html.escape(description_url, quote=True)}">{title}</a>'
        group_url = entry["reservation_urls"].get("group", "")
        individual_url = entry["reservation_urls"].get("individual", "")
        suspended_status = "Временно не проводится" if entry['city_suspended'] else None
        if show_group:
            group_status, group_slots = (
                (suspended_status, [])
                if suspended_status
                else status_cell_parts(statuses.get(site_status_key(group_url, "group")), group_url)
            )
        else:
            group_slots = []
            group_status = (
                "Подписка приостановлена"
                if paused_group
                else "Без изменений"
                if changed_subscriptions is not None and subscriptions is not None and group_key in subscriptions
                else "Не выбрано"
                if changed_subscriptions is None and subscriptions is not None and group_key not in subscriptions
                else "—"
            )
        if show_individual:
            individual_status, individual_slots = (
                (suspended_status, [])
                if suspended_status
                else status_cell_parts(
                    statuses.get(site_status_key(individual_url, "individual")), individual_url
                )
            )
        else:
            individual_slots = []
            individual_status = (
                "Подписка приостановлена"
                if paused_individual
                else "Без изменений"
                if changed_subscriptions is not None and subscriptions is not None and individual_key in subscriptions
                else "Не выбрано"
                if changed_subscriptions is None and subscriptions is not None and individual_key not in subscriptions
                else "—"
            )
        if changed_subscriptions:
            if show_group and group_key in changed_subscriptions:
                group_status = '<b>Изменилось:</b> ' + group_status
            if show_individual and individual_key in changed_subscriptions:
                individual_status = '<b>Изменилось:</b> ' + individual_status
        session_rows = max(1, len(group_slots), len(individual_slots))
        for session_index in range(session_rows):
            cells = []
            if session_index == 0:
                title_rowspan = f' rowspan="{session_rows}" valign="top"' if session_rows > 1 else ""
                cells.append(f"<td{title_rowspan}>{title}</td>")
            for status, slots in ((group_status, group_slots), (individual_status, individual_slots)):
                if session_index == 0:
                    content = status
                    if slots:
                        content += "<br>" + slots[0]
                    rowspan = (
                        f' rowspan="{session_rows}" valign="top"'
                        if session_rows > 1 and not slots
                        else ""
                    )
                    cells.append(f"<td{rowspan}>{content}</td>")
                elif slots:
                    content = slots[session_index] if session_index < len(slots) else "&nbsp;"
                    cells.append(f"<td>{content}</td>")
            rows.append("<tr>" + "".join(cells) + "</tr>")
    if subscriptions is not None:
        known_keys = {entry['key'] for entry in selected_catalog_entries(None)}
        suspended: dict[str, set[str]] = {}
        for selection in subscriptions:
            excursion_key, separator, mode = selection.rpartition('|')
            if separator and mode in ('group', 'individual') and excursion_key not in known_keys:
                suspended.setdefault(excursion_key, set()).add(mode)
        if suspended:
            rows.append('<tr><th colspan="3">Приостановленные подписки</th></tr>')
            for excursion_key, modes in sorted(suspended.items()):
                group_status = 'Подписка приостановлена' if 'group' in modes else '—'
                individual_status = 'Подписка приостановлена' if 'individual' in modes else '—'
                rows.append(
                    f"<tr><td>{html.escape(excursion_key)}</td>"
                    f"<td>{group_status}</td><td>{individual_status}</td></tr>"
                )
    rows.append("</table>")
    return "\n".join(rows)


def status_cards(
    statuses: dict,
    subscriptions: set[str] | None = None,
    changed_subscriptions: set[str] | None = None,
) -> str:
    rows = [
        "<h2>Экскурсии</h2>",
        f"<p>{html.escape(status_checked_label(statuses, subscriptions))}</p>",
    ]
    last_city_code = None
    for entry in ordered_status_entries(subscriptions, changed_subscriptions):
        group_key = subscription_key(entry["key"], "group")
        individual_key = subscription_key(entry["key"], "individual")
        show_group = "group" in entry["reservation_urls"] and (
            subscriptions is None or group_key in subscriptions
        )
        show_individual = "individual" in entry["reservation_urls"] and (
            subscriptions is None or individual_key in subscriptions
        )
        paused_group = (
            subscriptions is not None
            and group_key in subscriptions
            and "group" not in entry["reservation_urls"]
        )
        paused_individual = (
            subscriptions is not None
            and individual_key in subscriptions
            and "individual" not in entry["reservation_urls"]
        )
        if not show_group and not show_individual and not paused_group and not paused_individual:
            continue
        if entry["city_code"] != last_city_code:
            rows.append(f"<h3>{html.escape(entry['city_name'])}</h3>")
            last_city_code = entry["city_code"]
        title = html.escape(entry["name"])
        if entry["description_url"]:
            title = f'<a href="{html.escape(entry["description_url"], quote=True)}">{title}</a>'
        rows.append(f"<p><b>{title}</b></p>")
        suspended_status = "Временно не проводится" if entry["city_suspended"] else None
        for mode, label, show, key in (
            ("group", "👥 Группы", show_group, group_key),
            ("individual", "🧍 Индивидуально", show_individual, individual_key),
        ):
            url = entry["reservation_urls"].get(mode, "")
            if show:
                status, slots = (
                    (suspended_status, [])
                    if suspended_status
                    else status_cell_parts(statuses.get(site_status_key(url, mode)), url)
                )
            else:
                slots = []
                status = (
                    "Подписка приостановлена"
                    if (paused_group if mode == "group" else paused_individual)
                    else "Без изменений"
                    if changed_subscriptions is not None and subscriptions is not None and key in subscriptions
                    else "Не выбрано"
                    if changed_subscriptions is None and subscriptions is not None and key not in subscriptions
                    else "—"
                )
            changed_label = "<b>Изменилось:</b> " if show and changed_subscriptions and key in changed_subscriptions else ""
            rows.append(f"<p>{changed_label}{label}: {status}</p>")
            rows.extend(f"<p>• {slot}</p>" for slot in slots)
        rows.append("<hr/>")
    if subscriptions is not None:
        known_keys = {entry["key"] for entry in selected_catalog_entries(None)}
        suspended: dict[str, set[str]] = {}
        for selection in subscriptions:
            excursion_key, separator, mode = selection.rpartition("|")
            if separator and mode in ("group", "individual") and excursion_key not in known_keys:
                suspended.setdefault(excursion_key, set()).add(mode)
        if suspended:
            rows.append("<h3>Приостановленные подписки</h3>")
            for excursion_key, modes in sorted(suspended.items()):
                group_status = "Подписка приостановлена" if "group" in modes else "—"
                individual_status = "Подписка приостановлена" if "individual" in modes else "—"
                rows.append(
                    f"<p><b>{html.escape(excursion_key)}</b><br>"
                    f"👥 Группы: {group_status}<br>🧍 Индивидуально: {individual_status}</p>"
                )
    return "\n".join(rows)


def status_table(
    statuses: dict,
    subscriptions: set[str] | None = None,
    changed_subscriptions: set[str] | None = None,
    layout: str | None = None,
) -> str:
    selected_layout = layout or TELEGRAM_STATUS_LAYOUT
    if selected_layout == "vertical":
        return status_cards(statuses, subscriptions, changed_subscriptions)
    return _status_table(statuses, subscriptions, changed_subscriptions)


class RouteViews(dict):
    """One snapshot and clock per request; compute each route only on demand."""

    def __init__(self, statuses: dict, now: float | None = None):
        super().__init__()
        self.statuses = statuses
        self.now = time.time() if now is None else now

    def __missing__(self, key):
        route = catalog_index(CATALOG)['by_status'].get(key, {})
        value = route_status_view(self.statuses.get(key, {}), route.get('url', ''), self.now)
        self[key] = value
        return value


def city_availability_summary(city: dict, views: RouteViews) -> dict:
    if city.get("suspended", False):
        return {"available_excursion_count": 0, "availability_state": "suspended"}

    checked_routes = []
    available_excursion_count = 0
    for excursion in city.get("excursions", []):
        reservation_urls = excursion.get("reservation_urls") or {}
        excursion_has_slots = False
        for mode, url in reservation_urls.items():
            if not url:
                continue
            view = views[site_status_key(url, mode)]
            checked_routes.append(view)
            if view["state"] == "available" and not view["stale"] and view["slots"]:
                excursion_has_slots = True
        if excursion_has_slots:
            available_excursion_count += 1

    if available_excursion_count:
        availability_state = "available"
    elif checked_routes and all(
        view["state"] in ("available", "none")
        and view["last_success_epoch"] is not None
        and not view["stale"]
        for view in checked_routes
    ):
        availability_state = "none"
    else:
        availability_state = "unknown"

    return {
        "available_excursion_count": available_excursion_count,
        "availability_state": availability_state,
    }


def web_city_status_payload(city: dict, statuses: dict, catalog_updated_at: str,
                            views: RouteViews | None = None) -> dict:
    if views is None:
        views = RouteViews(statuses)
    excursions = []
    city_status_keys = set()
    for item in city.get("excursions", []):
        description_url = item.get("description_url", "")
        reservation_urls = item.get("reservation_urls") or {}
        availability = {}
        for mode in ("group", "individual"):
            url = reservation_urls.get(mode, "")
            key = site_status_key(url, mode) if url else ""
            if key and not city.get("suspended", False):
                city_status_keys.add(key)
            availability[mode] = (
                {**route_status_view({'state': 'unmonitored'}, url, views.now)}
                if city.get("suspended", False)
                else {**views[key], 'booking_url': url}
                if key
                else route_status_view({"state": "no_route"}, url, views.now)
            )
        excursions.append({
            "id": item.get("id", ""),
            "key": catalog_excursion_key(city, item),
            "name": item.get("name", ""),
            "description_url": description_url,
            "target_audience": item.get("target_audience", []),
            "duration": item.get("duration", ""),
            "availability": availability,
        })
    coverage = city_coverage(statuses, city_status_keys, views)
    return {
        "city_code": city.get("code", ""),
        "city_name": city.get("name", ""),
        "excursion_count": city.get("excursion_count", 0),
        "suspended": city.get("suspended", False),
        **city_availability_summary(city, views),
        "catalog_updated_at": catalog_updated_at,
        "monitored": bool(city_status_keys),
        "checked_at": coverage['time_range'],
        "coverage": coverage,
        "excursions": excursions,
    }


def format_catalog_updated_at(catalog: dict) -> str:
    catalog_updated_at = catalog.get("updated_at", "")
    try:
        parsed_catalog_time = datetime.fromisoformat(catalog_updated_at)
        if parsed_catalog_time.tzinfo is None:
            parsed_catalog_time = parsed_catalog_time.replace(tzinfo=MOSCOW)
        catalog_updated_at = parsed_catalog_time.astimezone(MOSCOW).strftime("%d.%m.%Y %H:%M:%S")
    except ValueError:
        pass
    return catalog_updated_at


class MiniAppAuthenticationError(ValueError):
    pass


def authenticate_miniapp_init_data(init_data: str) -> str:
    if not TOKEN or not init_data or len(init_data) > 16_384:
        raise MiniAppAuthenticationError("Не удалось подтвердить вход через Telegram.")
    parsed_items = urllib.parse.parse_qsl(init_data, keep_blank_values=True, strict_parsing=True)
    fields = {}
    for key, value in parsed_items:
        if key in fields:
            raise MiniAppAuthenticationError("Некорректные данные Telegram.")
        fields[key] = value
    received_hash = fields.get("hash", "")
    if not re.fullmatch(r"[0-9a-f]{64}", received_hash):
        raise MiniAppAuthenticationError("Некорректная подпись Telegram.")
    data_check_string = "\n".join(
        f"{key}={value}"
        for key, value in sorted(fields.items())
        if key != "hash"
    )
    secret_key = hmac.new(b"WebAppData", TOKEN.encode("utf-8"), hashlib.sha256).digest()
    expected_hash = hmac.new(
        secret_key,
        data_check_string.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(received_hash, expected_hash):
        raise MiniAppAuthenticationError("Подпись Telegram не прошла проверку.")
    try:
        auth_date = int(fields.get("auth_date", ""))
        user = json.loads(fields.get("user", "{}"))
        user_id = int(user["id"])
    except (ValueError, TypeError, KeyError, json.JSONDecodeError) as error:
        raise MiniAppAuthenticationError("В данных Telegram нет пользователя.") from error
    now = int(time.time())
    if auth_date > now + 300 or now - auth_date > 4 * 60 * 60:
        raise MiniAppAuthenticationError("Данные входа устарели. Закройте и заново откройте настройки бота.")
    return str(user_id)


def miniapp_catalog_payload(
    chat_id: str,
    all_subscriptions: set[str] | None = None,
    settings_version: str = '',
    status_layout: str | None = None,
    notification_mode: str | None = None,
    notify_on_closed_availability: bool | None = None,
) -> dict:
    entries = catalog_excursion_entries()
    if all_subscriptions is None:
        (
            all_subscriptions,
            settings_version,
            status_layout,
            notification_mode,
            notify_on_closed_availability,
        ) = storage.get_user_settings_snapshot(DATABASE_FILE, chat_id)
    elif (
        status_layout is None
        or notification_mode is None
        or notify_on_closed_availability is None
    ):
        (
            _,
            current_version,
            current_layout,
            current_mode,
            current_notify_on_closed,
        ) = storage.get_user_settings_snapshot(DATABASE_FILE, chat_id)
        if not settings_version:
            settings_version = current_version
        if status_layout is None:
            status_layout = current_layout
        if notification_mode is None:
            notification_mode = current_mode
        if notify_on_closed_availability is None:
            notify_on_closed_availability = current_notify_on_closed
    selectable_entries = [entry for entry in entries if not entry["city_suspended"]]
    cities_by_code = {}
    excursions = []
    valid_subscriptions = set()
    for entry in selectable_entries:
        modes = sorted(entry["reservation_urls"])
        if not modes:
            continue
        cities_by_code[entry["city_code"]] = {
            "code": entry["city_code"],
            "name": entry["city_name"],
        }
        for mode in modes:
            valid_subscriptions.add(subscription_key(entry["key"], mode))
        excursions.append({
            "key": entry["key"],
            "city_code": entry["city_code"],
            "name": entry["name"],
            "description_url": entry["description_url"],
            "target_audience": entry["target_audience"],
            "duration": entry["duration"],
            "modes": modes,
        })
    # Keep unavailable subscriptions visible and removable, including deleted catalog items.
    known = {item['key']: item for item in entries}
    paused = all_subscriptions - valid_subscriptions
    for selection in sorted(paused):
        key, mode = selection.rsplit('|', 1)
        entry = known.get(key, {})
        code = entry.get('city_code') or 'unavailable'
        cities_by_code.setdefault(code, {'code': code, 'name': entry.get('city_name') or 'Недоступные экскурсии'})
        item = next((item for item in excursions if item['key'] == key), None)
        if item is None:
            item = {'key': key, 'city_code': code, 'name': entry.get('name') or key,
                    'description_url': entry.get('description_url', ''),
                    'target_audience': entry.get('target_audience', []), 'duration': entry.get('duration', ''),
                    'modes': [], 'paused_modes': []}
            excursions.append(item)
        item.setdefault('paused_modes', []).append(mode)
    subscriptions = all_subscriptions
    return {
        "cities": sorted(cities_by_code.values(), key=lambda city: city["name"].casefold()),
        "excursions": excursions,
        "subscriptions": sorted(subscriptions),
        "settings_version": settings_version,
        "status_layout": status_layout,
        "availability_notification_mode": notification_mode or "all_changes",
        "notify_on_closed_availability": bool(notify_on_closed_availability),
        "default_status_layout": TELEGRAM_STATUS_LAYOUT,
    }


def process_miniapp_request(request_data: dict) -> dict:
    if not isinstance(request_data, dict):
        raise ValueError("Некорректный запрос.")
    chat_id = authenticate_miniapp_init_data(str(request_data.get("init_data") or ""))
    action = request_data.get("action")
    if action == "load":
        storage.ensure_user(DATABASE_FILE, chat_id)
        return {"ok": True, **miniapp_catalog_payload(chat_id)}
    if action != "save":
        raise ValueError("Неизвестная операция.")
    selections = request_data.get("subscriptions")
    if not isinstance(selections, list) or len(selections) > 1000:
        raise ValueError("Некорректный список подписок.")
    selected = set()
    for selection in selections:
        if not isinstance(selection, str):
            raise ValueError("Некорректная подписка.")
        selected.add(selection)
    (
        _,
        _,
        current_layout,
        current_notification_mode,
        current_notify_on_closed,
    ) = storage.get_user_settings_snapshot(DATABASE_FILE, chat_id)
    available = {
        subscription_key(entry["key"], mode)
        for entry in catalog_excursion_entries()
        if not entry["city_suspended"]
        for mode in entry["reservation_urls"]
    }
    version = request_data.get("settings_version")
    if not isinstance(version, str) or not version:
        raise ValueError("Не указана версия настроек. Перечитайте данные.")
    status_layout = request_data.get("status_layout", current_layout)
    if not isinstance(status_layout, str) or status_layout not in ("", "table", "vertical"):
        raise ValueError("Некорректный формат сообщений бота.")
    notification_mode = request_data.get(
        "availability_notification_mode", current_notification_mode
    )
    if not isinstance(notification_mode, str) or notification_mode not in (
        "all_changes",
        "increases_only",
    ):
        raise ValueError("Некорректный режим уведомлений.")
    notify_on_closed = request_data.get(
        "notify_on_closed_availability", current_notify_on_closed
    )
    if not isinstance(notify_on_closed, bool):
        raise ValueError("Некорректная настройка уведомлений о закрытии сеансов.")
    (
        saved,
        updated_version,
        saved_layout,
        saved_notification_mode,
        saved_notify_on_closed,
    ) = storage.save_user_settings_snapshot(
        DATABASE_FILE,
        chat_id,
        selected,
        version,
        status_layout,
        notification_mode,
        available,
        notify_on_closed,
    )
    return {
        "ok": True,
        **miniapp_catalog_payload(
            chat_id,
            saved,
            updated_version,
            saved_layout,
            saved_notification_mode,
            saved_notify_on_closed,
        ),
    }


def web_status_payload(city_code: str | None = None) -> dict:
    now = time.time()
    statuses = storage.get_statuses(DATABASE_FILE)
    with CATALOG_LOCK:
        catalog = CATALOG
    cities = catalog.get("cities", [])
    if not city_code:
        city_code = "nizhniy-novgorod"
    city_index = catalog_index(catalog)['cities']
    city = city_index.get(city_code)
    if city is None:
        city = city_index.get('nizhniy-novgorod')
    if city is None:
        city = {"code": city_code, "name": "", "excursions": []}
    catalog_updated_at = format_catalog_updated_at(catalog)
    views = RouteViews(statuses, now)
    payload = web_city_status_payload(city, statuses, catalog_updated_at, views)
    return {
        "cities": [
            {
                "code": item.get("code", ""),
                "name": item.get("name", ""),
                "excursion_count": item.get("excursion_count", 0),
                "suspended": item.get("suspended", False),
                **city_availability_summary(item, views),
            }
            for item in cities
        ],
        **payload,
    }


def web_availability_series_payload(query: dict) -> dict:
    city_code = query.get('branch', [''])[0]
    excursion_key = query.get('excursion', [''])[0]
    mode = query.get('mode', ['individual'])[0]
    days = int(query.get('days', ['7'])[0])
    if mode not in ('group', 'individual'):
        raise ValueError('mode должен быть group или individual.')
    with CATALOG_LOCK:
        index = catalog_index(CATALOG)
    if city_code not in index['cities']:
        raise ValueError('Город не найден.')
    entries = index['by_city'][city_code]
    if excursion_key:
        entries = [entry for entry in entries if entry['key'] == excursion_key]
        if not entries:
            raise ValueError('Экскурсия не найдена в выбранном городе.')
    keys = {site_status_key(entry['reservation_urls'][mode], mode) for entry in entries
            if not entry['city_suspended'] and entry['reservation_urls'].get(mode)}
    return storage.get_availability_series(DATABASE_FILE, keys, days, AVAILABILITY_HISTORY_DAYS)


def web_all_status_payload(compact: bool = False) -> dict:
    now = time.time()
    statuses = storage.get_statuses(DATABASE_FILE)
    with CATALOG_LOCK:
        catalog = CATALOG
    cities = catalog.get("cities", [])
    catalog_updated_at = format_catalog_updated_at(catalog)
    views = RouteViews(statuses, now)
    city_payloads = [
        web_city_status_payload(city, statuses, catalog_updated_at, views)
        for city in cities
    ]
    status_keys = set(catalog_index(catalog)['by_status'])
    coverage = city_coverage(statuses, status_keys, views)
    if compact:
        for city in city_payloads:
            city['excursions'] = [item for item in city['excursions'] if any(
                result['state'] == 'available' and result['slots'] and not result['stale']
                for result in item['availability'].values()) and not city['suspended']]
            for item in city['excursions']:
                for result in item['availability'].values():
                    result.pop('last_availability', None)
    return {
        "catalog_updated_at": catalog_updated_at,
        "monitored": bool(status_keys),
        "checked_at": coverage["time_range"],
        "coverage": coverage,
        "cities": city_payloads,
    }


def service_progress(statuses: dict | None = None, now: float | None = None) -> dict:
    now = time.time() if now is None else now
    routes = catalog_booking_routes()
    if statuses is None:
        statuses = storage.get_statuses(DATABASE_FILE)
    coverage = city_coverage(statuses, {route['status_key'] for route in routes}, RouteViews(statuses, now))
    scheduler = scheduler_snapshot()
    with SITE_CHECK_LOCK:
        active_age = max((now - epoch for epoch in SITE_ACTIVE_SINCE.values()), default=0)
        waiting_age = max((now - epoch for epoch in SITE_ENQUEUED.values()), default=0)
        pending = bool(SITE_ENQUEUED or SITE_IN_PROGRESS)
        cooldown_routes = sum(value > time.monotonic() for value in SITE_RETRY_AFTER.values())
        queued_routes = dict(SITE_ENQUEUED)
        fast_urls = set(SITE_FAST_URLS)
        active_urls = set(SITE_IN_PROGRESS)
    current_time = datetime.fromtimestamp(now, MOSCOW)
    overdue_queued = sum(
        now - epoch > max(
            120,
            2 * (SITE_FAST_REFRESH_SECONDS if url in fast_urls else configured_site_interval(current_time)),
        )
        for url, epoch in queued_routes.items() if url not in active_urls
    )
    last_scan = scheduler['last_scan_epoch']
    last_completed = last_scan or max((
        value.get('completed_epoch', 0) for value in statuses.values()
    ), default=0)
    never_checked = bool(routes) and coverage['checked_routes'] == 0
    starting = never_checked and not last_scan and now - SERVICE_STARTED <= 60
    delayed = active_age > 60
    delayed = delayed or (never_checked and not last_scan and now - SERVICE_STARTED > 60)
    delayed = delayed or overdue_queued > 0
    poll = dict(TELEGRAM_POLL)
    poll_age = now - (poll['last_success_epoch'] or SERVICE_STARTED)
    polling_ok = poll['state'] == 'running' and poll_age <= 90
    if poll['state'] == 'paused':
        polling_ok = now <= poll['pause_until'] + 90
    outbox_age = now - (OUTBOX_HEARTBEAT or SERVICE_STARTED)
    return {'state': 'starting' if starting else 'delayed' if delayed else 'running' if pending else 'idle',
            'progress_ok': not starting and not delayed and outbox_age <= 60 and TELEGRAM_DELIVERY['state'] != 'auth_error',
            'last_completed_check_epoch': last_completed or None,
            'fresh_route_fraction': (coverage['total_routes'] - coverage['problem_routes']) / coverage['total_routes'] if coverage['total_routes'] else 1.0,
            'coverage': coverage, 'oldest_queued_route_age_seconds': waiting_age,
            'overdue_queued_routes': overdue_queued,
            'oldest_active_check_age_seconds': active_age, 'routes_in_retry_pause': cooldown_routes,
            'outbox_heartbeat_age_seconds': outbox_age, 'last_delivery_epoch': LAST_DELIVERY_EPOCH or None,
            'notification_queue': storage.queue_metrics(DATABASE_FILE, now),
            'telegram_delivery': dict(TELEGRAM_DELIVERY),
            'telegram_poll': {**poll, 'age_seconds': poll_age, 'ok': polling_ok}}


class BoundedHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 32

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.slots = threading.BoundedSemaphore(32)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            try:
                request.settimeout(1)
                request.sendall(b'HTTP/1.1 503 Service Unavailable\r\nRetry-After: 5\r\nContent-Length: 0\r\nConnection: close\r\n\r\n')
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()


def is_loopback_address(address: str) -> bool:
    try:
        return ipaddress.ip_address(address).is_loopback
    except ValueError:
        return False


class StatusRequestHandler(BaseHTTPRequestHandler):
    read_timeout = 5

    def setup(self):
        self.request.settimeout(self.read_timeout)
        super().setup()

    def handle(self):
        def expire():
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        deadline = threading.Timer(20, expire)
        deadline.daemon = True
        deadline.start()
        try:
            super().handle()
        finally:
            deadline.cancel()

    def _send_json(self, status_code: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        try:
            self._do_GET()
        except sqlite3.Error as error:
            set_storage_health(error)
            self._send_json(503, {'ok': False, 'error': 'Хранилище временно недоступно. Повторите запрос позже.'})

    def _do_GET(self) -> None:
        parsed_url = urllib.parse.urlsplit(self.path)
        path = parsed_url.path
        if path == "/healthz":
            self._send_json(200, {"ok": True})
            return
        if path == "/readyz":
            if not is_loopback_address(self.client_address[0]):
                self.send_error(404)
                return
            now = time.time()
            scheduler = scheduler_snapshot()
            heartbeat_age = (
                now - scheduler["heartbeat_epoch"]
                if scheduler["heartbeat_epoch"]
                else None
            )
            database_ok = DATABASE_READY
            if database_ok:
                try:
                    statuses = storage.get_statuses(DATABASE_FILE)
                    set_storage_health()
                except Exception as error:
                    database_ok = False
                    set_storage_health(error)
            with STORAGE_HEALTH_LOCK:
                database_ok = database_ok and STORAGE_HEALTH["ok"]
            scheduler_ok = (
                scheduler["state"] in ("running", "idle")
                and heartbeat_age is not None
                and heartbeat_age <= 10
            )
            site_workers_alive = sum(worker.is_alive() for worker in SITE_QUEUE_THREADS)
            outbox_alive = OUTBOX_THREAD is not None and OUTBOX_THREAD.is_alive()
            workers_ok = site_workers_alive == 4 and outbox_alive
            progress = service_progress(statuses, now) if database_ok else {}
            ready = database_ok and scheduler_ok and workers_ok and progress.get('progress_ok', False) and progress.get('telegram_poll', {}).get('ok', False)
            self._send_json(
                200 if ready else 503,
                {
                    "ok": ready,
                    "database": "ok" if database_ok else "error",
                    "scheduler": scheduler["state"],
                    "heartbeat_age_seconds": heartbeat_age,
                    "scheduler_ok": scheduler_ok,
                    "site_workers_alive": site_workers_alive,
                    "outbox_worker_alive": outbox_alive,
                    "workers_ok": workers_ok,
                    "successful_checks": scheduler["successful_checks"],
                    "failed_checks": scheduler["failed_checks"],
                    "restart_count": scheduler["restart_count"],
                    'progress': progress,
                },
            )
            return
        if path == "/health":
            with STORAGE_HEALTH_LOCK:
                storage_ok = STORAGE_HEALTH["ok"]
            self._send_json(
                200 if storage_ok else 503,
                {
                    "ok": storage_ok,
                    "storage": "ok" if storage_ok else "error",
                },
            )
            return
        if path == "/api/availability-series":
            try:
                payload = web_availability_series_payload(urllib.parse.parse_qs(parsed_url.query))
            except ValueError as error:
                self._send_json(400, {'ok': False, 'error': str(error)})
                return
            self._send_json(200, payload)
            return
        if path == "/api/changes":
            query = urllib.parse.parse_qs(parsed_url.query)
            try:
                limit = int(query.get('limit', ['30'])[0])
                offset = int(query.get('offset', ['0'])[0])
                cursor_detected_at = query.get('cursor_detected_at', [''])[0]
                cursor_event_id = query.get('cursor_event_id', [''])[0]
                if bool(cursor_detected_at) != bool(cursor_event_id):
                    raise ValueError('Курсор должен содержать время и идентификатор события.')
                history = storage.get_availability_history(
                    DATABASE_FILE,
                    city=query.get('city', [''])[0],
                    query=query.get('q', [''])[0],
                    mode=query.get('mode', [''])[0],
                    limit=limit,
                    offset=offset,
                    cursor=(cursor_detected_at, cursor_event_id) if cursor_detected_at else None,
                    include_cities=False,
                )
            except ValueError as error:
                self._send_json(400, {'ok': False, 'error': str(error)})
                return
            self._send_json(200, history)
            return
        if path == "/api/status":
            query = urllib.parse.parse_qs(parsed_url.query)
            if query.get("all", [""])[0] == "1":
                status_payload = web_all_status_payload(compact=query.get('compact', [''])[0] == '1')
            else:
                branch = query.get("branch", [""])[0]
                status_payload = web_status_payload(branch)
            payload = json.dumps(status_payload, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        asset_types = {
            "/favicon.svg": "image/svg+xml; charset=utf-8",
            "/favicon.ico": "image/x-icon",
            "/icon-32.png": "image/png",
            "/icon-48.png": "image/png",
            "/icon-192.png": "image/png",
            "/icon-512.png": "image/png",
            "/apple-touch-icon.png": "image/png",
            "/site.webmanifest": "application/manifest+json; charset=utf-8",
            "/social-preview.png": "image/png",
            "/robots.txt": "text/plain; charset=utf-8",
            "/sitemap.xml": "application/xml; charset=utf-8",
        }
        if path in asset_types:
            asset_file = Path(__file__).parent / "web" / path.lstrip("/")
            try:
                payload = asset_file.read_bytes()
            except OSError:
                self.send_error(500, "Asset is unavailable")
                return
            self.send_response(200)
            self.send_header("Content-Type", asset_types[path])
            self.send_header("Cache-Control", "public, max-age=86400")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        if path == "/settings":
            web_file = SETTINGS_WEB_FILE
        elif path == "/privacy":
            web_file = PRIVACY_WEB_FILE
        elif path == "/changes":
            web_file = CHANGES_WEB_FILE
        elif path in ("/", "/index.html"):
            web_file = STATUS_WEB_FILE
        else:
            self.send_error(404)
            return
        try:
            payload = web_file.read_bytes()
        except OSError:
            self.send_error(500, "Status page is unavailable")
            return
        content_type = "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_POST(self) -> None:
        if urllib.parse.urlsplit(self.path).path == "/internal/check":
            if self.client_address[0] != "127.0.0.1":
                self._send_json(403, {"ok": False, "error": "Команда доступна только внутри контейнера."})
                return
            if not DATABASE_READY or scheduler_snapshot()["state"] not in ("running", "idle"):
                self._send_json(503, {"ok": False, "error": "Планировщик ещё не готов. Повторите команду позже."})
                return
            SITE_CHECK_REQUESTED.set()
            self._send_json(202, {
                "ok": True,
                "message": "Внеочередная проверка всех страниц записи запрошена. Результаты появятся в таблице сайта.",
            })
            return
        if urllib.parse.urlsplit(self.path).path != "/api/miniapp/settings":
            self.send_error(404)
            return
        origin = self.headers.get("Origin", "")
        expected_origin = urllib.parse.urlsplit(STATUS_WEB_URL)
        if origin and expected_origin.netloc and origin != f"{expected_origin.scheme}://{expected_origin.netloc}":
            self._send_json(403, {"ok": False, "error": "Источник запроса не разрешён."})
            return
        try:
            content_length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            content_length = 0
        if content_length <= 0 or content_length > 65_536:
            self._send_json(400, {"ok": False, "error": "Некорректный размер запроса."})
            return
        try:
            request_data = json.loads(self.rfile.read(content_length).decode("utf-8"))
            response = process_miniapp_request(request_data)
        except TimeoutError:
            self.close_connection = True
            self._send_json(408, {'ok': False, 'error': 'Истекло время чтения запроса.'})
            return
        except sqlite3.Error as error:
            set_storage_health(error)
            self._send_json(503, {'ok': False, 'error': 'Хранилище временно недоступно. Повторите запрос позже.'})
            return
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._send_json(400, {"ok": False, "error": "Не удалось прочитать запрос."})
            return
        except MiniAppAuthenticationError as error:
            self._send_json(401, {"ok": False, "error": str(error)})
            return
        except storage.SettingsConflictError as error:
            self._send_json(409, {"ok": False, "error": str(error)})
            return
        except ValueError as error:
            self._send_json(400, {"ok": False, "error": str(error)})
            return
        except Exception as error:
            print(f"Ошибка настроек Mini App: {error}", flush=True)
            self._send_json(500, {"ok": False, "error": "Не удалось сохранить настройки."})
            return
        self._send_json(200, response)


def start_status_server() -> None:
    server = BoundedHTTPServer(("0.0.0.0", STATUS_WEB_PORT), StatusRequestHandler)
    thread = threading.Thread(target=server.serve_forever, name="status-web", daemon=True)
    thread.start()
    print(f"Страница экскурсий запущена на порту {STATUS_WEB_PORT}.", flush=True)


def _check_site_route(
    route: dict,
    minimum_age_seconds: float,
    state: dict,
    expected_interval_seconds: int,
    metric_mode: str | None = None,
) -> str:
    url = route["url"]
    metric_mode = metric_mode or route_performance_mode(url)
    now = time.monotonic()
    with SITE_CHECK_LOCK:
        if url in SITE_IN_PROGRESS:
            return "skipped"
        if SITE_RETRY_AFTER.get(url, 0) > now:
            return "skipped"
        last_checked = SITE_LAST_CHECKED.get(url)
        if last_checked is not None and now - last_checked < minimum_age_seconds:
            return "skipped"
        SITE_IN_PROGRESS.add(url)
        SITE_ACTIVE_SINCE[url] = time.time()
        is_retry = SITE_FAILURE_COUNTS.get(url, 0) > 0
        previous_attempt_epoch = SITE_LAST_ATTEMPT_EPOCH.get(url)
        SITE_LAST_CHECKED[url] = now
        SITE_LAST_ATTEMPT_EPOCH[url] = time.time()

    try:
        status_name = route["status_key"].rsplit("|", 1)[0]
        attempt_epoch = time.time()
        attempt_at = datetime.fromtimestamp(attempt_epoch, MOSCOW).strftime("%d.%m.%Y %H:%M:%S")
        fetch_started = time.monotonic()
        try:
            _, result = fetch_page(((status_name, route["mode"]), url))
        except Exception as error:
            result = {"state": "error", "detail": f"Ошибка проверки: {error}"}
        ROUTE_PERFORMANCE.observe(metric_mode, 'museum_response', time.monotonic() - fetch_started)
        ROUTE_PERFORMANCE.increment(metric_mode, 'museum_attempts')
        if is_retry:
            ROUTE_PERFORMANCE.increment(metric_mode, 'museum_retries')
        http_status = int(result.get('http_status', 0) or 0)
        if http_status == 429:
            ROUTE_PERFORMANCE.increment(metric_mode, 'museum_429')
        elif http_status >= 500:
            ROUTE_PERFORMANCE.increment(metric_mode, 'museum_5xx')
        previous = state.setdefault("statuses", {}).get(route["status_key"], {})
        previous_availability = previous.get("last_availability")
        if not isinstance(previous_availability, dict) and previous.get("state") in ("available", "none"):
            previous_availability = {
                "state": previous["state"],
                "slots": previous.get("slots", []),
            }
        previous_success_epoch = previous.get("last_success_epoch")
        if previous_success_epoch is None and previous.get("state") in ("available", "none"):
            previous_success_epoch = previous.get("checked_epoch")
        is_success = result["state"] in ("available", "none")
        if is_success:
            with SITE_CHECK_LOCK:
                SITE_FAILURE_COUNTS.pop(url, None)
                SITE_RETRY_AFTER.pop(url, None)
        elif result.get("http_status") == 429 or int(result.get("http_status", 0)) >= 500:
            with SITE_CHECK_LOCK:
                failure_count = SITE_FAILURE_COUNTS.get(url, 0) + 1
                SITE_FAILURE_COUNTS[url] = failure_count
                exponential_delay = min(300, 30 * (2 ** min(failure_count - 1, 4)))
                retry_delay = result.get("retry_after") or random.uniform(
                    exponential_delay * 0.75,
                    exponential_delay * 1.25,
                )
                SITE_RETRY_AFTER[url] = time.monotonic() + retry_delay
        success_epoch = time.time() if is_success else previous_success_epoch
        success_at = (
            datetime.fromtimestamp(success_epoch, MOSCOW).strftime("%d.%m.%Y %H:%M:%S")
            if is_success
            else previous.get("last_success_at", "")
        )
        last_availability = (
            {"state": result["state"], "slots": result.get("slots", [])}
            if is_success
            else previous_availability
        )
        try:
            previous_consecutive_errors = int(previous.get("consecutive_errors", 0))
        except (TypeError, ValueError):
            previous_consecutive_errors = 0
        consecutive_errors = 0 if is_success else previous_consecutive_errors + 1
        error_started_epoch = (
            None
            if is_success
            else previous.get("error_started_epoch") or attempt_epoch
        )
        monitoring_error_alerted = (
            False if is_success else bool(previous.get("monitoring_error_alerted", False))
        )
        payload = {
            **result,
            "state": result["state"],
            "slots": result.get("slots", []) if is_success else [],
            "checked_at": attempt_at,
            "checked_epoch": attempt_epoch,
            "completed_epoch": time.time(),
            "retry_after_epoch": time.time() + max(0, SITE_RETRY_AFTER.get(url, 0) - time.monotonic()),
            "last_attempt_at": attempt_at,
            "last_attempt_epoch": attempt_epoch,
            "actual_interval_seconds": (
                round(attempt_epoch - previous_attempt_epoch, 1)
                if previous_attempt_epoch is not None
                else None
            ),
            "expected_interval_seconds": expected_interval_seconds,
            "last_success_at": success_at,
            "last_success_epoch": success_epoch,
            "last_availability": last_availability,
            "error": "" if is_success else result.get("detail", result["state"]),
            "consecutive_errors": consecutive_errors,
            "error_started_epoch": error_started_epoch,
            "monitoring_error_alerted": monitoring_error_alerted,
        }
        statuses = state.setdefault("statuses", {})
        was_checked = previous_availability is not None
        availability_changed = (
            result["state"] == "available"
            and (
                not isinstance(previous_availability, dict)
                or result.get("slots") != previous_availability.get("slots")
            )
        )
        changed = is_success and (
            (
                was_checked
                and (
                    previous_availability is None
                    or result["state"] != previous_availability.get("state")
                )
            )
            or availability_changed
            or (not was_checked and result["state"] == "available")
        )
        event_id = None
        changed_keys = set(route["subscription_keys"])
        if changed:
            event_source = json.dumps(
                [route["status_key"], attempt_epoch, result["state"], result.get("slots")],
                ensure_ascii=False,
                sort_keys=True,
            )
            event_id = hashlib.sha256(event_source.encode("utf-8")).hexdigest()

        error_event_id = None
        admin_messages = {}
        admin_channel_messages = {}
        if (
            not is_success
            and consecutive_errors >= MONITORING_ERROR_NOTIFICATION_THRESHOLD
            and not monitoring_error_alerted
        ):
            error_source = f"{route['status_key']}|monitoring-error|{error_started_epoch}"
            error_event_id = hashlib.sha256(error_source.encode("utf-8")).hexdigest()
            payload["monitoring_error_alerted"] = True
            detail = payload["error"] or "Неизвестная ошибка проверки"
            error_message = (
                f"Сбой мониторинга страницы записи после {consecutive_errors} проверок подряд.\n"
                f"Тип: {route['mode']}\nСтраница: {url}\nОшибка: {detail}"
            )
            admin_messages = {
                admin_id: {
                    "method": "sendMessage",
                    "chat_id": admin_id,
                    "message": error_message,
                }
                for admin_id in ADMIN_IDS
            }
        if event_id:
            if TELEGRAM_ADMIN_CHANNEL_ID:
                admin_channel_messages = {
                    TELEGRAM_ADMIN_CHANNEL_ID: {
                        "method": "sendRichMessage",
                        "chat_id": TELEGRAM_ADMIN_CHANNEL_ID,
                    }
                }

        with STATUS_LOCK:
            def create_message(chat_id: str, selected: set[str]) -> dict:
                return {
                    "method": "sendRichMessage",
                    "chat_id": chat_id,
                }

            def create_error_message(chat_id: str, selected: set[str]) -> dict:
                return {
                    "method": "sendMessage",
                    "chat_id": chat_id,
                    "message": (
                        "Сбой мониторинга выбранной вами страницы записи. "
                        f"Ошибок подряд: {consecutive_errors}. Последняя ошибка: {payload['error']}"
                    ),
                }

            try:
                storage.save_status_and_enqueue(
                    DATABASE_FILE,
                    route["status_key"],
                    payload,
                    event_id,
                    changed_keys,
                    create_message,
                    error_event_id=error_event_id,
                    error_message_factory=create_error_message,
                    admin_messages=admin_messages,
                    admin_channel_messages=admin_channel_messages,
                    history_associations=availability_history_associations(route) if event_id else None,
                    digest_window=(
                        NOTIFICATION_DIGEST_SILENCE_SECONDS,
                        NOTIFICATION_DIGEST_MAX_SECONDS,
                    ),
                )
            except Exception as error:
                set_storage_health(error, route['status_key'])
                with SITE_CHECK_LOCK:
                    SITE_RETRY_AFTER[url] = max(
                        SITE_RETRY_AFTER.get(url, 0),
                        time.monotonic() + SITE_WRITE_RETRY_SECONDS,
                    )
                raise
            statuses[route["status_key"]] = payload
            set_storage_health(component=route['status_key'])
        with SITE_CHECK_LOCK:
            SITE_LAST_CHECKED[url] = time.monotonic()
            SITE_LAST_ATTEMPT_EPOCH[url] = attempt_epoch
        return result["state"]
    except Exception as error:
        print(f"Не удалось обновить страницу записи {url}: {error}", flush=True)
        return "error"
    finally:
        with SITE_CHECK_LOCK:
            SITE_IN_PROGRESS.discard(url)
            SITE_ACTIVE_SINCE.pop(url, None)


def _site_queue_worker() -> None:
    while True:
        priority, sequence, route, minimum_age_seconds, expected_interval_seconds, state = SITE_ROUTE_QUEUE.get()
        with SITE_CHECK_LOCK:
            if SITE_SCHEDULED.get(route["url"]) != (priority, sequence):
                SITE_ROUTE_QUEUE.task_done()
                continue
            enqueued_at = SITE_ENQUEUED.get(route['url'], time.time())
        ROUTE_PERFORMANCE.observe(
            route_performance_mode(priority=priority),
            'queue_wait',
            time.time() - enqueued_at,
        )
        try:
            # Re-evaluate the interval at dequeue: the fast window or last
            # subscription may have disappeared while the route was waiting.
            expected_interval_seconds = route_refresh_interval(route['url'], time.time())
            minimum_age_seconds = 0 if priority == -1 else expected_interval_seconds
            result = _check_site_route(
                route,
                minimum_age_seconds,
                state,
                expected_interval_seconds,
                route_performance_mode(priority=priority),
            )
            if result not in ("skipped",):
                record_scheduler_scan(int(result in ("available", "none")), int(result in ("error", "unknown")))
        except Exception as error:
            print(f"Ошибка проверки страницы записи {route['url']}: {error}", flush=True)
        finally:
            with SITE_CHECK_LOCK:
                if SITE_SCHEDULED.get(route["url"]) == (priority, sequence):
                    SITE_SCHEDULED.pop(route["url"], None)
                    SITE_ENQUEUED.pop(route['url'], None)
            SITE_ROUTE_QUEUE.task_done()


def _schedule_site_routes(
    routes: list[dict],
    state: dict,
    minimum_age_seconds: float,
    expected_interval_seconds: int,
    priority: int,
) -> None:
    global SITE_QUEUE_SEQUENCE
    with SITE_CHECK_LOCK:
        for route in routes:
            url = route["url"]
            if url in SITE_IN_PROGRESS:
                continue
            if SITE_RETRY_AFTER.get(url, 0) > time.monotonic():
                continue
            if time.monotonic() - SITE_LAST_CHECKED.get(url, float('-inf')) < minimum_age_seconds:
                continue
            scheduled = SITE_SCHEDULED.get(url)
            if scheduled and scheduled[0] <= priority:
                continue
            if scheduled:
                SITE_ROUTE_QUEUE.remove_url(url)
            # Upgrade an ordinary entry when its fast window opens. Workers
            # ignore superseded entries; RouteQueue bounds the fast burst.
            SITE_QUEUE_SEQUENCE += 1
            SITE_SCHEDULED[url] = (priority, SITE_QUEUE_SEQUENCE)
            SITE_ENQUEUED.setdefault(url, time.time())
            SITE_ROUTE_QUEUE.put((
                priority,
                SITE_QUEUE_SEQUENCE,
                route,
                minimum_age_seconds,
                expected_interval_seconds,
                state,
            ))


def _start_site_queue_workers() -> None:
    global SITE_QUEUE_WORKERS_STARTED
    with SITE_CHECK_LOCK:
        SITE_QUEUE_WORKERS_STARTED = True
        running_numbers = {
            int(worker.name.rsplit("-", 1)[1])
            for worker in SITE_QUEUE_THREADS
            if worker.is_alive()
        }
        for worker_number in range(1, 5):
            if worker_number in running_numbers:
                continue
            worker = threading.Thread(
                target=_site_queue_worker,
                name=f"site-check-{worker_number}",
                daemon=True,
            )
            SITE_QUEUE_THREADS.append(worker)
            worker.start()


def _outbox_notification_health_component(notification_id: int) -> str:
    return f'outbox_notification:{notification_id}'


def _persist_notification_state(notification_id: int, operation, *arguments):
    component = _outbox_notification_health_component(notification_id)
    try:
        result = operation(*arguments)
        state = storage.get_notification_state(DATABASE_FILE, notification_id)
    except Exception as error:
        set_storage_health(error, component)
        raise
    if state is None or state in ('sent', 'cancelled', 'failed'):
        set_storage_health(component=component)
    return result


def _clear_terminal_notification_health() -> None:
    with STORAGE_HEALTH_LOCK:
        components = [
            component for component in STORAGE_HEALTH['errors']
            if component.startswith('outbox_notification:')
        ]
    for component in components:
        _, _, notification_id = component.partition(':')
        try:
            state = storage.get_notification_state(DATABASE_FILE, int(notification_id))
        except sqlite3.Error as error:
            set_storage_health(error, 'outbox_claim')
            return
        if state is None or state in ('sent', 'cancelled', 'failed'):
            set_storage_health(component=component)


def _cancel_notification_delivery(notification: dict, reason: str) -> None:
    _persist_notification_state(
        notification['id'], storage.cancel_notification, DATABASE_FILE, notification['id'], reason
    )
    ROUTE_PERFORMANCE.increment(notification_performance_mode(notification), 'cancelled')


def _defer_notification_for_refresh(notification: dict, route_url: str, reason: str) -> None:
    if not route_url:
        _cancel_notification_delivery(notification, 'Страница записи отсутствует в каталоге.')
        return
    now = time.time()
    stale_after_seconds = max(120, 2 * route_refresh_interval(route_url, now))
    result = _persist_notification_state(
        notification['id'], storage.defer_notification_until_refresh, DATABASE_FILE,
        notification['id'], reason, stale_after_seconds,
    )
    if result == 'awaiting_refresh':
        _request_priority_site_check(route_url)


def _availability_notification_context(
    notification: dict,
    route_keys: set[str],
) -> tuple[set[str], str, bool]:
    if notification['kind'] == 'admin_channel_availability':
        return set(route_keys), TELEGRAM_STATUS_LAYOUT, False
    subscriptions, _, layout = storage.get_user_settings(DATABASE_FILE, notification['chat_id'])
    admin_all = notification['kind'] == 'admin_availability' and storage.get_admin_all_notifications(
        DATABASE_FILE, notification['chat_id']
    )
    selected = set(route_keys) if admin_all else subscriptions
    return selected, layout or TELEGRAM_STATUS_LAYOUT, admin_all


def _session_slots_by_key(slots: list[dict] | None) -> dict[tuple[str, str], int]:
    result = {}
    for slot in slots or []:
        if not isinstance(slot, dict):
            continue
        date_text = str(slot.get('date') or '')
        time_text = str(slot.get('time') or '')
        seats = slot.get('seats')
        if not date_text or not time_text or isinstance(seats, bool):
            continue
        try:
            count = int(seats)
        except (TypeError, ValueError):
            continue
        if count > 0:
            result[(date_text, time_text)] = count
    return result


def availability_seat_changes(previous: dict | None, current: dict) -> list[dict]:
    """Compare seats by the session's date and time, including first sightings and closures."""
    previous_slots = _session_slots_by_key(previous.get('slots') if previous else None)
    current_slots = _session_slots_by_key(current.get('slots'))
    first_observation = previous is None
    changes = []
    for date_text, time_text in sorted(set(previous_slots) | set(current_slots)):
        old_count = previous_slots.get((date_text, time_text))
        new_count = current_slots.get((date_text, time_text))
        if first_observation:
            kind = 'first_seen'
        elif old_count is None:
            kind = 'new'
        elif new_count is None:
            kind = 'closed'
        elif new_count > old_count:
            kind = 'increased'
        elif new_count < old_count:
            kind = 'decreased'
        else:
            kind = 'unchanged'
        changes.append({
            'date': date_text,
            'time': time_text,
            'previous_seats': old_count,
            'current_seats': new_count,
            'kind': kind,
        })
    return changes


def _digest_session_label(change: dict) -> str:
    """Describe the net change using the same session labels as the history page."""
    session = f"{change['date']} · {change['time']}"
    previous = change['previous_seats']
    current = change['current_seats']
    kind = change['kind']
    if kind == 'closed':
        return f'{session} · мест нет (было {previous})'
    if kind == 'new':
        return f'{session} · +{current} {seat_word(current)}'
    if kind == 'first_seen':
        label = f'{session} · мест: {current}'
        observed = change.get('observed_seats')
        if observed is not None and observed != current:
            label += f' (при первом наблюдении было {observed})'
        return label
    return f'{session} · мест: {previous} → {current}'


def _digest_checked_label(statuses: dict, status_keys: set[str]) -> str | None:
    coverage = city_coverage(statuses, status_keys)
    if coverage['last_successful_at'] == 'Нет данных':
        return None
    return f"Проверено {coverage['last_successful_at']}"


def _digest_session_order(change: dict) -> tuple:
    try:
        date = datetime.strptime(change['date'], '%d.%m.%Y').date()
    except (TypeError, ValueError):
        return (1, change['date'], change['time'])
    return (0, date.isoformat(), change['time'])


def _digest_item_units(records: list[dict]) -> list[dict]:
    units = []
    for record in records:
        change = record['change']
        city_key = (record['city_code'], record['city_name'])
        excursion_key = (city_key, record['excursion_key'])
        mode_key = (excursion_key, record['mode'], record['status_key'])
        city_tag = city_hashtag(record['city_name'])
        title = html.escape(record['excursion_name'])
        description_url = html.escape(record['description_url'], quote=True)
        if description_url:
            title = f'<a href="{description_url}">{title}</a>'
        mode_label = '👥 Групповая запись' if record['mode'] == 'group' else '🚶 Индивидуальная запись'
        state_label = (
            '🟢 Есть доступные сеансы' if record['state'] == 'available'
            else '🔴 Доступных сеансов нет'
        )
        label = html.escape(_digest_session_label(change))
        booking_url = html.escape(record['booking_url'], quote=True)
        if booking_url and change['kind'] != 'closed':
            label = f'<a href="{booking_url}">{label}</a>'
        units.append({
            'city_key': city_key,
            'excursion_key': excursion_key,
            'mode_key': mode_key,
            'city_header': f'<h3>{html.escape(city_tag or record["city_name"])}</h3>',
            'excursion_header': f'<p><b>{title}</b></p>',
            'mode_header': f'<p>{mode_label}<br/>{state_label}</p><p><b>Сеансы</b></p>',
            'html': f'<p>{label}</p>',
        })
    return units


def _rich_message_block_count(message_html: str) -> int:
    return len(re.findall(
        r'<(?:h[1-6]|p|hr|table|tr|th|td|ul|ol|li|blockquote|pre|details|summary)',
        message_html,
        re.IGNORECASE,
    ))


def _compose_digest_pages(
    units: list[dict],
    is_channel: bool,
    checked_label: str | None = None,
) -> list[str]:
    if not units:
        return []

    def compose(part: list[dict], index: int, total: int) -> str:
        body = []
        if checked_label:
            body.append(f'<p>{html.escape(checked_label)}</p>')
        if total > 1:
            label = 'Часть' if is_channel else 'Страница'
            body.append(f'<p>{label} {index} из {total}</p>')
        city_key = excursion_key = mode_key = None
        for unit in part:
            if unit['city_key'] != city_key:
                if city_key is not None:
                    body.append('<hr/>')
                body.append(unit['city_header'])
                city_key = unit['city_key']
                excursion_key = mode_key = None
            if unit['excursion_key'] != excursion_key:
                if excursion_key is not None:
                    body.append('<hr/>')
                body.append(unit['excursion_header'])
                excursion_key = unit['excursion_key']
                mode_key = None
            if unit['mode_key'] != mode_key:
                body.append(unit['mode_header'])
                mode_key = unit['mode_key']
            body.append(unit['html'])
        return ''.join(body)

    def exceeds_limit(message: str) -> bool:
        return (
            len(message.encode('utf-8')) > TELEGRAM_RICH_MESSAGE_MAX_BYTES
            or _rich_message_block_count(message) > TELEGRAM_RICH_MESSAGE_MAX_BLOCKS - 20
        )

    excursion_groups: dict[tuple, list[dict]] = {}
    for unit in units:
        excursion_groups.setdefault(unit['excursion_key'], []).append(unit)

    pages_units: list[list[dict]] = []
    current: list[dict] = []
    for group in excursion_groups.values():
        if not exceeds_limit(compose(current + group, 999, 999)):
            current.extend(group)
            continue
        if current:
            pages_units.append(current)
            current = []
        if not exceeds_limit(compose(group, 999, 999)):
            current = group
            continue
        for unit in group:
            if exceeds_limit(compose(current + [unit], 999, 999)):
                if not current or exceeds_limit(compose([unit], 999, 999)):
                    raise ValueError('Одна запись превышает безопасный размер сообщения sendRichMessage.')
                pages_units.append(current)
                current = []
            current.append(unit)
    if current:
        pages_units.append(current)
    pages = [compose(part, index, len(pages_units)) for index, part in enumerate(pages_units, 1)]
    if any(
        len(page.encode('utf-8')) > TELEGRAM_RICH_MESSAGE_MAX_BYTES
        or _rich_message_block_count(page) >= TELEGRAM_RICH_MESSAGE_MAX_BLOCKS
        for page in pages
    ):
        raise ValueError('Дайджест превышает проверенный предел метода sendRichMessage.')
    return pages


def _build_availability_digest_pages(notification: dict, recipient: str) -> list[str]:
    digest_id = notification.get('digest_id') or ''
    digest = storage.get_notification_digest(DATABASE_FILE, digest_id)
    if digest is None or digest['chat_id'] != recipient:
        return []
    is_channel = digest['is_channel']
    if is_channel and (
        not TELEGRAM_ADMIN_CHANNEL_ID or recipient != str(TELEGRAM_ADMIN_CHANNEL_ID)
    ):
        return []

    if is_channel:
        selected = set()
        notification_mode = TELEGRAM_CHANNEL_AVAILABILITY_MODE
        notify_on_closed = False
    else:
        (
            selected,
            _,
            _,
            notification_mode,
            notify_on_closed,
        ) = storage.get_user_settings_snapshot(DATABASE_FILE, recipient)

    grouped_events: dict[str, list[dict]] = {}
    for event in digest['events']:
        if event['expires_at'] <= time.time():
            continue
        grouped_events.setdefault(event['status_key'], []).append(event)
    if not grouped_events:
        return []

    status_keys = set(grouped_events)
    statuses = storage.get_statuses(DATABASE_FILE, status_keys)
    route_index = catalog_index(CATALOG)['by_status']
    records = []
    for status_key, events in grouped_events.items():
        route = route_index.get(status_key, {})
        route_keys = set(route.get('subscription_keys', set()))
        route_url = route.get('url', '')
        if not route_keys or not route_url:
            continue
        result = statuses.get(status_key, {})
        latest_event = events[-1]
        if str(result.get('availability_version', 'legacy')) != str(latest_event['version']):
            continue
        stale = _stale_availability_route(statuses, {status_key}, status_key)
        if stale:
            continue
        current_snapshot = result.get('last_availability') or result
        if not isinstance(current_snapshot, dict) or current_snapshot.get('state') not in ('available', 'none'):
            continue
        current_snapshot = {
            'state': current_snapshot.get('state'),
            'slots': current_snapshot.get('slots', []),
        }
        if current_snapshot != {'state': latest_event['new_state'], 'slots': latest_event['new_slots']}:
            continue

        previous_snapshot = None
        first_event = events[0]
        first_observation = first_event['record_type'] == 'initial'
        if first_event['previous_state'] is not None:
            previous_snapshot = {
                'state': first_event['previous_state'],
                'slots': first_event['previous_slots'] or [],
            }
        comparison_snapshot = previous_snapshot
        if first_observation:
            comparison_snapshot = {
                'state': first_event['new_state'],
                'slots': first_event['new_slots'],
            }
        changes = availability_seat_changes(comparison_snapshot, current_snapshot)
        if first_observation:
            observed_slots = _session_slots_by_key(comparison_snapshot['slots'])
            for change in changes:
                session_key = (change['date'], change['time'])
                if session_key in observed_slots:
                    change['observed_seats'] = observed_slots[session_key]
                    if notification_mode == 'increases_only' and change['current_seats'] is not None:
                        change['kind'] = 'first_seen'
                    elif change['kind'] == 'unchanged':
                        change['kind'] = 'first_seen'
        if notification_mode == 'increases_only':
            allowed_kinds = {'first_seen', 'new', 'increased'}
            if not is_channel and notify_on_closed:
                allowed_kinds.add('closed')
            changes = [change for change in changes if change['kind'] in allowed_kinds]
        else:
            changes = [change for change in changes if change['kind'] != 'unchanged']
            if not is_channel and not notify_on_closed:
                changes = [change for change in changes if change['kind'] != 'closed']
        if not changes:
            continue

        allowed_selections = set(route_keys) if is_channel else selected & route_keys
        associations = {}
        for event in events:
            event_selections = set(event['selections']) & allowed_selections
            for association in event['associations']:
                selection = f"{association['excursion_key']}|{status_key.rsplit('|', 1)[1]}"
                if selection in event_selections:
                    associations[association['excursion_key']] = association
        for association in associations.values():
            for change in changes:
                records.append({
                    'city_code': association['city_code'],
                    'city_name': association['city_name'],
                    'excursion_key': association['excursion_key'],
                    'excursion_name': association['excursion_name'],
                    'description_url': association['description_url'],
                    'booking_url': association['booking_url'] or route_url,
                    'mode': status_key.rsplit('|', 1)[1],
                    'status_key': status_key,
                    'state': current_snapshot['state'],
                    'change': change,
                })

    if not records:
        return []
    unique_records = {}
    for record in records:
        key = (
            record['city_code'], record['excursion_key'], record['mode'], record['status_key'],
            record['change']['date'], record['change']['time'],
        )
        unique_records[key] = record
    ordered_records = sorted(
        unique_records.values(),
        key=lambda item: (
            item['city_name'].casefold(), item['city_code'],
            item['excursion_name'].casefold(), item['excursion_key'],
            item['mode'], item['status_key'], _digest_session_order(item['change']),
        ),
    )
    units = _digest_item_units(ordered_records)
    checked_label = _digest_checked_label(statuses, {record['status_key'] for record in ordered_records})
    return _compose_digest_pages(units, is_channel, checked_label)


def _stale_availability_route(
    statuses: dict,
    status_keys: set[str],
    target_status_key: str,
) -> tuple[str, str] | None:
    routes = catalog_index(CATALOG)['by_status']
    now = time.time()
    for status_key in status_keys:
        route = routes.get(status_key, {})
        result = statuses.get(status_key, {})
        if status_key == target_status_key:
            availability = result.get('last_availability') or result
            result = {**result, **availability}
        view = route_status_view(result, route.get('url', ''), now)
        if view['stale']:
            return status_key, route.get('url', '')
    return None


def _defer_stale_summary_route(notification: dict, stale_route: tuple[str, str]) -> None:
    status_key, route_url = stale_route
    reason = 'Ожидает свежего подтверждения доступности.'
    if not route_url:
        _cancel_notification_delivery(notification, 'Страница записи отсутствует в каталоге.')
    elif status_key == notification['status_key']:
        _defer_notification_for_refresh(notification, route_url, reason)
    else:
        _persist_notification_state(
            notification['id'], storage.defer_notification, DATABASE_FILE,
            notification['id'], reason, 1,
        )
        _request_priority_site_check(route_url)


def _request_stale_digest_routes(notification: dict, recipient: str) -> bool:
    digest = storage.get_notification_digest(DATABASE_FILE, notification.get('digest_id', ''))
    if digest is None:
        return False
    if digest['is_channel']:
        if not TELEGRAM_ADMIN_CHANNEL_ID or recipient != str(TELEGRAM_ADMIN_CHANNEL_ID):
            return False
        selected = None
    else:
        selected, _, _, _, _ = storage.get_user_settings_snapshot(DATABASE_FILE, recipient)
    grouped = {}
    for event in digest['events']:
        if event['expires_at'] > time.time():
            grouped.setdefault(event['status_key'], []).append(event)
    stale_found = False
    statuses = storage.get_statuses(DATABASE_FILE, set(grouped))
    for status_key, events in grouped.items():
        route = catalog_index(CATALOG)['by_status'].get(status_key, {})
        if not route.get('url'):
            continue
        if selected is not None and not any(event['selections'] & selected for event in events):
            continue
        latest = events[-1]
        result = statuses.get(status_key, {})
        if str(result.get('availability_version', 'legacy')) != str(latest['version']):
            continue
        stale = _stale_availability_route(statuses, {status_key}, status_key)
        if stale:
            stale_found = True
            if stale[1]:
                _request_priority_site_check(stale[1])
    return stale_found


def _notification_ready_to_send(notification: dict, recipient: str, message: dict) -> bool:
    guard = storage.get_notification_delivery_guard(DATABASE_FILE, notification['id'])
    if guard is None or guard['state'] != 'processing':
        return False
    if guard['expires_at'] <= time.time():
        _cancel_notification_delivery(notification, 'Срок актуальности уведомления истёк.')
        return False

    kind = notification['kind']
    if kind == 'admin_channel_availability' and (
        not TELEGRAM_ADMIN_CHANNEL_ID or recipient != str(TELEGRAM_ADMIN_CHANNEL_ID)
    ):
        _cancel_notification_delivery(notification, 'Канал уведомлений отключён или изменился.')
        return False

    if kind == 'availability_digest':
        digest = storage.get_notification_digest(DATABASE_FILE, notification.get('digest_id', ''))
        if digest is None or digest['state'] != 'processing' or digest['chat_id'] != recipient:
            _cancel_notification_delivery(notification, 'Окно дайджеста больше недоступно.')
            return False
        if digest['is_channel'] and (
            not TELEGRAM_ADMIN_CHANNEL_ID or recipient != str(TELEGRAM_ADMIN_CHANNEL_ID)
        ):
            _cancel_notification_delivery(notification, 'Канал уведомлений отключён или изменился.')
            return False
        pages = _build_availability_digest_pages(notification, recipient)
        if not pages:
            if _request_stale_digest_routes(notification, recipient):
                _persist_notification_state(
                    notification['id'], storage.defer_notification_digest_until_refresh,
                    DATABASE_FILE, notification['id'],
                    'Дайджест ждёт свежего подтверждения доступности.',
                )
                return False
            _cancel_notification_delivery(notification, 'В дайджесте не осталось актуальных событий.')
            return False
        verified_pages = _build_availability_digest_pages(notification, recipient)
        if pages != verified_pages:
            _persist_notification_state(
                notification['id'], storage.defer_notification, DATABASE_FILE,
                notification['id'], 'Настройки или статусы изменились при формировании дайджеста.', 1,
            )
            return False
        digest = storage.get_notification_digest(DATABASE_FILE, notification['digest_id'])
        if digest is None:
            _cancel_notification_delivery(notification, 'Окно дайджеста больше недоступно.')
            return False
        if digest['delivered_parts'] and pages != digest['pages']:
            _cancel_notification_delivery(
                notification,
                'Состояние событий изменилось после отправки части дайджеста.',
            )
            return False
        if digest['telegram_message_id'] is None and not digest['delivered_parts']:
            storage.save_notification_digest_rendered_pages(
                DATABASE_FILE, notification['digest_id'], pages
            )
            digest = storage.get_notification_digest(DATABASE_FILE, notification['digest_id'])
        message['_digest_pages'] = digest['pages'] or pages
        message['message'] = message['_digest_pages'][0]
        guard = storage.get_notification_delivery_guard(DATABASE_FILE, notification['id'])
        if guard is None or guard['state'] != 'processing':
            return False
        if guard['expires_at'] <= time.time():
            _cancel_notification_delivery(notification, 'Срок актуальности уведомления истёк.')
            return False
        return True

    if kind in ('availability', 'admin_availability', 'admin_channel_availability'):
        status_key = notification['status_key']
        route = catalog_index(CATALOG)['by_status'].get(status_key, {})
        route_url = route.get('url', '')
        route_keys = set(route.get('subscription_keys', set()))
        if not route_keys:
            _cancel_notification_delivery(notification, 'Маршрут отсутствует в каталоге.')
            return False

        for render_attempt in range(2):
            if kind == 'admin_channel_availability' and (
                not TELEGRAM_ADMIN_CHANNEL_ID or recipient != str(TELEGRAM_ADMIN_CHANNEL_ID)
            ):
                _cancel_notification_delivery(notification, 'Канал уведомлений отключён или изменился.')
                return False

            selected, layout, admin_all = _availability_notification_context(notification, route_keys)
            changed = route_keys & selected
            if not selected or not changed:
                _cancel_notification_delivery(
                    notification, 'Подписка отключена или маршрут отсутствует в каталоге.'
                )
                return False

            status_keys = selected_status_keys(selected) | {status_key}
            statuses = storage.get_statuses(DATABASE_FILE, status_keys)
            result = statuses.get(status_key, {})
            if str(result.get('availability_version', 'legacy')) != str(notification['version']):
                _cancel_notification_delivery(notification, 'Событие заменено более актуальным статусом.')
                return False

            stale_route = _stale_availability_route(statuses, status_keys, status_key)
            if stale_route:
                _defer_stale_summary_route(notification, stale_route)
                return False

            availability = result.get('last_availability') or result
            delivery_statuses = dict(statuses)
            delivery_statuses[status_key] = {**result, **availability}
            message_html = status_table(delivery_statuses, selected, changed, layout)
            if kind == 'admin_channel_availability':
                city_tags = dict.fromkeys(
                    city_hashtag(entry['city_name'])
                    for entry in selected_catalog_entries(selected)
                    if entry['city_name']
                )
                tags = ' '.join(tag for tag in city_tags if tag)
                if tags:
                    if not message_html.endswith("<hr/>"):
                        message_html = f"{message_html}\n<hr/>"
                    message_html = f"{message_html}\n<p>{tags}</p>"
            message['message'] = message_html

            latest_selected, latest_layout, latest_admin_all = _availability_notification_context(
                notification, route_keys
            )
            if kind == 'admin_channel_availability' and (
                not TELEGRAM_ADMIN_CHANNEL_ID or recipient != str(TELEGRAM_ADMIN_CHANNEL_ID)
            ):
                _cancel_notification_delivery(notification, 'Канал уведомлений отключён или изменился.')
                return False
            latest_status_keys = selected_status_keys(latest_selected) | {status_key}
            latest_statuses = storage.get_statuses(DATABASE_FILE, latest_status_keys)
            latest_result = latest_statuses.get(status_key, {})
            if str(latest_result.get('availability_version', 'legacy')) != str(notification['version']):
                _cancel_notification_delivery(notification, 'Событие заменено более актуальным статусом.')
                return False

            context_changed = (
                latest_selected != selected
                or latest_layout != layout
                or latest_admin_all != admin_all
                or latest_statuses != statuses
            )
            if context_changed:
                if render_attempt == 0:
                    continue
                stale_route = _stale_availability_route(
                    latest_statuses, latest_status_keys, status_key
                )
                if stale_route:
                    _defer_stale_summary_route(notification, stale_route)
                else:
                    _persist_notification_state(
                        notification['id'], storage.defer_notification, DATABASE_FILE,
                        notification['id'], 'Сводка изменилась во время формирования сообщения.', 1,
                    )
                return False

            stale_route = _stale_availability_route(latest_statuses, latest_status_keys, status_key)
            if stale_route:
                _defer_stale_summary_route(notification, stale_route)
                return False

            guard = storage.get_notification_delivery_guard(DATABASE_FILE, notification['id'])
            if guard is None or guard['state'] != 'processing':
                return False
            if guard['expires_at'] <= time.time():
                _cancel_notification_delivery(notification, 'Срок актуальности уведомления истёк.')
                return False
            return True

    elif kind in ('user_error', 'admin_error'):
        incident = storage.get_statuses(DATABASE_FILE, {notification['status_key']}).get(
            notification['status_key'], {}
        )
        if incident.get('state') not in ('error', 'unknown') or not incident.get('incident_version') or \
                str(incident['incident_version']) != str(notification['version']):
            _cancel_notification_delivery(notification, 'Сбой устранён или заменён другим событием.')
            return False
        route = catalog_index(CATALOG)['by_status'].get(notification['status_key'], {})
        route_keys = set(route.get('subscription_keys', set()))
        if not route_keys:
            _cancel_notification_delivery(notification, 'Маршрут отсутствует в каталоге.')
            return False
        if kind == 'admin_error' and recipient not in {str(admin_id) for admin_id in ADMIN_IDS}:
            _cancel_notification_delivery(notification, 'Получатель больше не является администратором.')
            return False
        if kind == 'user_error' and not storage.user_error_notification_is_active(
            DATABASE_FILE, notification['id'], recipient, route_keys
        ):
            _cancel_notification_delivery(
                notification, 'Подписка на сбои маршрута отключена или отсутствует в каталоге.'
            )
            return False

    guard = storage.get_notification_delivery_guard(DATABASE_FILE, notification['id'])
    if guard is None or guard['state'] != 'processing':
        return False
    if guard['expires_at'] <= time.time():
        _cancel_notification_delivery(notification, 'Срок актуальности уведомления истёк.')
        return False
    return True


def deliver_one_notification() -> bool:
    global OUTBOX_HEARTBEAT, LAST_DELIVERY_EPOCH
    OUTBOX_HEARTBEAT = time.time()
    if TELEGRAM_DELIVERY['pause_until'] > OUTBOX_HEARTBEAT:
        return False
    if TELEGRAM_DELIVERY['state'] == 'auth_error':
        try:
            telegram('getMe')
        except (OSError, urllib.error.URLError, json.JSONDecodeError, TelegramAPIError) as error:
            TELEGRAM_DELIVERY.update(pause_until=time.time() + TELEGRAM_AUTH_RETRY_SECONDS, last_error=str(error))
            print(f"Не удалось восстановить авторизацию Telegram: {error}", flush=True)
            return False
        TELEGRAM_DELIVERY.update(state='running', pause_until=0.0, last_error='')
    try:
        notification = storage.claim_notification(
            DATABASE_FILE,
            time.time(),
            on_cancelled=record_notification_cancellations,
        )
    except Exception as error:
        set_storage_health(error, 'outbox_claim')
        raise
    set_storage_health(component='outbox_claim')
    _clear_terminal_notification_health()
    if notification is None:
        return False
    metric_mode = notification_performance_mode(notification)
    try:
        message = dict(notification['payload'])
        if notification['kind'] == 'admin_channel_availability' and (
            not TELEGRAM_ADMIN_CHANNEL_ID
            or str(notification['chat_id']) != str(TELEGRAM_ADMIN_CHANNEL_ID)
        ):
            _cancel_notification_delivery(notification, 'Канал уведомлений отключён или изменился.')
            return True
        recipient = str(notification['chat_id'])
        message['chat_id'] = recipient
        if notification['kind'] == 'availability_digest':
            digest = storage.get_notification_digest(DATABASE_FILE, notification.get('digest_id', ''))
            if digest is None:
                _cancel_notification_delivery(notification, 'Окно дайджеста больше недоступно.')
                return True
            if not digest['is_channel'] and digest['telegram_message_id'] is not None:
                _persist_notification_state(
                    notification['id'], storage.finish_notification,
                    DATABASE_FILE, notification['id'],
                )
                LAST_DELIVERY_EPOCH = time.time()
                OUTBOX_HEARTBEAT = time.time()
                return True
        if notification['kind'] in ('user_error', 'admin_error'):
            incident = storage.get_statuses(DATABASE_FILE, {notification['status_key']}).get(
                notification['status_key'], {}
            )
            if incident.get('state') not in ('error', 'unknown') or not incident.get('incident_version') or \
                    str(incident['incident_version']) != str(notification['version']):
                _cancel_notification_delivery(notification, 'Сбой устранён или заменён другим событием.')
                return True
            if notification['kind'] == 'admin_error' and recipient not in {
                str(admin_id) for admin_id in ADMIN_IDS
            }:
                _cancel_notification_delivery(notification, 'Получатель больше не является администратором.')
                return True
            if notification['kind'] == 'user_error' and not storage.user_error_notification_is_active(
                DATABASE_FILE, notification['id'], recipient
            ):
                _cancel_notification_delivery(notification, 'Подписка на оповещения о сбоях отключена.')
                return True
        if not _notification_ready_to_send(notification, recipient, message):
            return True
        if notification['attempts'] > 1:
            ROUTE_PERFORMANCE.increment(metric_mode, 'telegram_retries')
        if notification['kind'] == 'availability_digest':
            pages = message['_digest_pages']
            digest = storage.get_notification_digest(DATABASE_FILE, notification['digest_id'])
            if digest is None:
                _cancel_notification_delivery(notification, 'Окно дайджеста больше недоступно.')
                return True
            if digest['is_channel']:
                for page_index in range(digest['delivered_parts'], len(pages)):
                    send_rich_message(recipient, pages[page_index])
                    storage.mark_notification_digest_part_delivered(
                        DATABASE_FILE, notification['digest_id'], page_index + 1
                    )
            else:
                page_count = len(pages)
                reply_markup = digest_pagination_keyboard(
                    notification['digest_id'], 0, page_count
                )
                response = (
                    send_rich_message(recipient, pages[0], reply_markup)
                    if reply_markup
                    else send_rich_message(recipient, pages[0])
                )
                result = response.get('result', {}) if isinstance(response, dict) else {}
                message_id = result.get('message_id') if isinstance(result, dict) else None
                if isinstance(message_id, bool) or not isinstance(message_id, int):
                    if len(pages) > 1:
                        raise TelegramTransportError(
                            'sendRichMessage', 'ответ не содержит message_id для навигации дайджеста'
                        )
                elif not storage.save_notification_digest_pages(
                    DATABASE_FILE,
                    notification['digest_id'],
                    recipient,
                    message_id,
                    pages,
                ):
                    raise sqlite3.OperationalError('не удалось сохранить состояние страниц дайджеста')
        elif message['method'] == 'sendMessage':
            send_message(recipient, message['message'])
        else:
            send_rich_message(recipient, message['message'])
        try:
            created_at = datetime.fromisoformat(notification['created_at'])
            if created_at.tzinfo is None:
                created_at = created_at.replace(tzinfo=timezone.utc)
            created_epoch = created_at.timestamp()
        except (KeyError, TypeError, ValueError):
            created_epoch = time.time()
        ROUTE_PERFORMANCE.observe(metric_mode, 'delivery', time.time() - created_epoch)
    except (OSError, urllib.error.URLError, json.JSONDecodeError, TelegramAPIError) as error:
        if isinstance(error, TelegramAPIError):
            if error.error_code == 429:
                ROUTE_PERFORMANCE.increment(metric_mode, 'telegram_429')
            elif error.error_code >= 500:
                ROUTE_PERFORMANCE.increment(metric_mode, 'telegram_5xx')
        if isinstance(error, TelegramAPIError) and error.error_code == 401:
            TELEGRAM_DELIVERY.update(state='auth_error', pause_until=time.time() + TELEGRAM_AUTH_RETRY_SECONDS,
                                     last_error=str(error))
            _persist_notification_state(
                notification['id'], storage.defer_notification, DATABASE_FILE,
                notification['id'], str(error), TELEGRAM_AUTH_RETRY_SECONDS,
            )
            print(f"Авторизация Telegram отклонена; доставка приостановлена: {error}", flush=True)
            return False
        permanent = isinstance(error, TelegramAPIError) and 400 <= error.error_code < 500 and error.error_code != 429
        if permanent:
            _persist_notification_state(
                notification['id'], storage.fail_notification, DATABASE_FILE,
                notification['id'], str(error),
            )
        else:
            _persist_notification_state(
                notification['id'], storage.retry_notification, DATABASE_FILE,
                notification['id'], notification['attempts'], str(error),
                error.retry_after if isinstance(error, TelegramAPIError) else None,
            )
        print(f"Доставка {notification['id']}: {'постоянная ошибка' if permanent else 'повтор запланирован'}: {error}", flush=True)
    except sqlite3.Error as error:
        set_storage_health(error, _outbox_notification_health_component(notification['id']))
        raise
    else:
        TELEGRAM_DELIVERY.update(state='running', pause_until=0.0, last_error='')
        _persist_notification_state(
            notification['id'], storage.finish_notification, DATABASE_FILE, notification['id']
        )
        LAST_DELIVERY_EPOCH = time.time()
    OUTBOX_HEARTBEAT = time.time()
    return True


def notification_outbox_loop() -> None:
    while True:
        try:
            if not deliver_one_notification():
                time.sleep(1)
        except Exception as error:
            print(f"Ошибка обработчика очереди уведомлений: {error}", flush=True)
            time.sleep(3)


def schedule_due_routes(routes: list[dict], state: dict, watch_time: bool, selected_keys: set[str]) -> None:
    fast = [route for route in routes if watch_time and route['subscription_keys'] & selected_keys]
    fast_urls = {route['url'] for route in fast}
    with SITE_CHECK_LOCK:
        SITE_FAST_URLS.clear()
        SITE_FAST_URLS.update(fast_urls)
    ordinary = [route for route in routes if route['url'] not in fast_urls]
    ordinary_interval = configured_site_interval()
    _schedule_site_routes(ordinary, state, ordinary_interval, ordinary_interval, 1)
    _schedule_site_routes(fast, state, SITE_FAST_REFRESH_SECONDS, SITE_FAST_REFRESH_SECONDS, 0)


def initialize_fast_route_schedule(routes: list[dict], now: datetime | None = None) -> None:
    now = datetime.now(MOSCOW) if now is None else now
    watch_time = is_watch_time(now)
    selected_keys = storage.get_all_subscription_keys(DATABASE_FILE) if watch_time else set()
    if watch_time and TELEGRAM_ADMIN_CHANNEL_ID:
        selected_keys.update(
            selection for route in routes for selection in route['subscription_keys']
        )
    fast_urls = {
        route['url'] for route in routes if watch_time and route['subscription_keys'] & selected_keys
    }
    with SITE_CHECK_LOCK:
        SITE_FAST_URLS.clear()
        SITE_FAST_URLS.update(fast_urls)


def _request_priority_site_check(url: str) -> None:
    with SITE_CHECK_LOCK:
        SITE_PRIORITY_REQUESTS.add(url)


def _schedule_requested_priority_routes(routes: list[dict], state: dict) -> set[str]:
    with SITE_CHECK_LOCK:
        requested_urls = set(SITE_PRIORITY_REQUESTS)
        SITE_PRIORITY_REQUESTS.clear()
    if not requested_urls:
        return set()
    selected_routes = [route for route in routes if route['url'] in requested_urls]
    if selected_routes:
        _schedule_site_routes(selected_routes, state, 0, SITE_FAST_REFRESH_SECONDS, -1)
    return {route['url'] for route in selected_routes}


def _schedule_waiting_notification_checks(routes: list[dict], state: dict) -> set[str]:
    status_keys = storage.notification_refresh_status_keys(DATABASE_FILE)
    selected_routes = [route for route in routes if route['status_key'] in status_keys]
    if selected_routes:
        _schedule_site_routes(selected_routes, state, 0, SITE_FAST_REFRESH_SECONDS, -1)
    return {route['url'] for route in selected_routes}


def site_availability_loop(state: dict) -> None:
    routes = catalog_booking_routes()
    _start_site_queue_workers()
    if not routes:
        print("Проверка сайта: в catalog.json нет ссылок на страницы записи.", flush=True)
        while not routes:
            update_scheduler(state="idle", heartbeat_epoch=time.time(), last_error="")
            time.sleep(5)
            routes = catalog_booking_routes()

    saved_statuses = storage.get_statuses(DATABASE_FILE)
    now_epoch = time.time()
    now_monotonic = time.monotonic()
    for route in routes:
        saved = saved_statuses.get(route['status_key'], {})
        checked_epoch = saved.get('completed_epoch', saved.get('checked_epoch'))
        retry_epoch = saved.get('retry_after_epoch')
        if retry_epoch is not None and float(retry_epoch) > now_epoch:
            with SITE_CHECK_LOCK:
                SITE_RETRY_AFTER[route['url']] = now_monotonic + float(retry_epoch) - now_epoch
        try:
            age = max(0, now_epoch - float(checked_epoch))
        except (TypeError, ValueError):
            continue
        with SITE_CHECK_LOCK:
            SITE_LAST_CHECKED[route["url"]] = now_monotonic - age

    waiting_urls = _schedule_waiting_notification_checks(routes, state)
    if waiting_urls:
        print(f"Повторная проверка ожидающих уведомлений: {len(waiting_urls)} страниц записи.", flush=True)

    print(f"Проверка сайта запущена: {len(routes)} уникальных страниц записи.", flush=True)
    night_schedule = "выключено"
    if SITE_NIGHT_REFRESH_SECONDS:
        night_schedule = (
            f"каждые {SITE_NIGHT_REFRESH_SECONDS} с. "
            f"с {SITE_NIGHT_START[0]:02d}:{SITE_NIGHT_START[1]:02d} "
            f"до {SITE_NIGHT_END[0]:02d}:{SITE_NIGHT_END[1]:02d} МСК"
        )
    print(
        f"Расписание: обычное — раз в {SITE_REFRESH_SECONDS} с.; "
        f"ускоренное — раз в {SITE_FAST_REFRESH_SECONDS} с.; ночное — {night_schedule}.",
        flush=True,
    )
    _start_site_queue_workers()
    update_scheduler(state="running", heartbeat_epoch=time.time(), last_error="")
    next_cleanup = 0.0
    while True:
        _start_site_queue_workers()
        update_scheduler(heartbeat_epoch=time.time())
        _schedule_requested_priority_routes(routes, state)
        watch_time = is_watch_time(datetime.now(MOSCOW))
        selected_keys = storage.get_all_subscription_keys(DATABASE_FILE) if watch_time else set()
        if watch_time and TELEGRAM_ADMIN_CHANNEL_ID:
            selected_keys.update(
                selection
                for route in routes
                for selection in route['subscription_keys']
            )
        if SITE_CHECK_REQUESTED.is_set():
            SITE_CHECK_REQUESTED.clear()
            _schedule_site_routes(routes, state, 0, configured_site_interval(), -1)
            print(
                f"Внеочередная проверка сайта: {len(routes)} страниц записи; "
                "текущие проверки и паузы после ошибок сайта сохраняются.",
                flush=True,
            )
        schedule_due_routes(routes, state, watch_time, selected_keys)
        if time.monotonic() >= next_cleanup:
            storage.cleanup_database(DATABASE_FILE, availability_history_days=AVAILABILITY_HISTORY_DAYS)
            next_cleanup = time.monotonic() + 3600
        SITE_CHECK_REQUESTED.wait(1)


def site_availability_supervisor(state: dict) -> None:
    while True:
        try:
            update_scheduler(state="starting", heartbeat_epoch=time.time())
            site_availability_loop(state)
        except Exception as error:
            scheduler = scheduler_snapshot()
            update_scheduler(
                state="restarting",
                heartbeat_epoch=time.time(),
                last_error=str(error)[:1000],
                restart_count=scheduler["restart_count"] + 1,
            )
            print(f"Планировщик проверок завершился; повторный запуск через 5 с: {error}", flush=True)
            time.sleep(5)


def second_tuesday(year: int, month: int) -> datetime:
    first = datetime(year, month, 1, tzinfo=MOSCOW)
    days_until_tuesday = (1 - first.weekday()) % 7
    return first + timedelta(days=days_until_tuesday + 7)


def is_watch_time(now: datetime) -> bool:
    opening = second_tuesday(now.year, now.month).replace(hour=WATCH_START[0], minute=WATCH_START[1])
    closing = opening.replace(hour=WATCH_END[0], minute=WATCH_END[1])
    return opening <= now < closing


def is_night_time(now: datetime) -> bool:
    current_minute = now.hour * 60 + now.minute
    start_minute = SITE_NIGHT_START[0] * 60 + SITE_NIGHT_START[1]
    end_minute = SITE_NIGHT_END[0] * 60 + SITE_NIGHT_END[1]
    if start_minute < end_minute:
        return start_minute <= current_minute < end_minute
    return current_minute >= start_minute or current_minute < end_minute


def handle_update(state: dict, update: dict, update_id: int | None = None) -> bool:
    callback = update.get("callback_query")
    if callback:
        return handle_callback(state, callback, update_id)
    message = update.get("message", {})
    text = message.get("text", "").strip().split("@", 1)[0].split()
    if not text:
        return
    chat_id = message["chat"]["id"]
    chat_key = str(chat_id)
    command = text[0].lower()
    if message["chat"].get("type") != "private":
        send_message(chat_id, "Настраивать уведомления можно в личном чате с ботом.")
    elif command == "/start":
        storage.ensure_user(DATABASE_FILE, chat_key)
        subscriptions = storage.get_subscriptions(DATABASE_FILE, chat_key)
        send_message(
            chat_id,
            welcome_message(),
            parse_mode="HTML",
            reply_markup=command_keyboard(chat_id),
        )
        show_subscription_panel(chat_id, subscriptions)
    elif command in ("/watch", "/settings", "/subscribe"):
        storage.ensure_user(DATABASE_FILE, chat_key)
        subscriptions = storage.get_subscriptions(DATABASE_FILE, chat_key)
        show_subscription_panel(chat_id, subscriptions)
    elif command == "/status":
        statuses = storage.get_statuses(DATABASE_FILE)
        selected = storage.get_subscriptions(DATABASE_FILE, chat_key)
        if selected:
            layout = storage.get_user_status_layout(DATABASE_FILE, chat_key) or TELEGRAM_STATUS_LAYOUT
            send_rich_message(
                chat_id,
                status_table(statuses, selected, layout=layout),
            )
        else:
            if chat_key in ADMIN_IDS and TELEGRAM_ADMIN_CHANNEL_ID:
                send_message(
                    chat_id,
                    "Личные уведомления выключены. Изменения каталога публикуются в канале "
                    f"{html.escape(TELEGRAM_ADMIN_CHANNEL_ID)}.",
                    parse_mode="HTML",
                )
            else:
                send_message(chat_id, "Уведомления сейчас выключены. Настроить: /settings")
    elif command == "/privacy":
        send_message(chat_id, privacy_message())
    elif command == "/delete_me":
        if update_id is None:
            storage.delete_user_data(DATABASE_FILE, chat_key)
        elif not storage.process_user_update(DATABASE_FILE, update_id, chat_key, 'delete'):
            return True
        send_message(
            chat_id,
            "Данные удалены из рабочей базы бота: профиль, подписки и ожидающие уведомления. "
            "Ранее отправленные или находившиеся в отправке сообщения и архивные копии не удаляются. "
            "Чтобы настроить уведомления заново, отправьте /start.",
        )
        return update_id is not None
    elif command == "/admin":
        requester_id = str(message.get("from", {}).get("id", ""))
        if requester_id in ADMIN_IDS and chat_key == requester_id:
            show_admin_panel(chat_id)
        elif requester_id in ADMIN_IDS:
            send_message(chat_id, "Команда администратора доступна только в личном чате с ботом.")
        else:
            send_message(chat_id, "Команда доступна только администратору бота.")
    elif command in ("/admin_all_on", "/admin_all_off"):
        send_message(chat_id, "Общие изменения доступности теперь публикуются в канале.")
    elif command in ("/stop", "/unsubscribe"):
        if update_id is None:
            storage.set_subscriptions(DATABASE_FILE, chat_key, set())
        elif not storage.process_user_update(DATABASE_FILE, update_id, chat_key, 'stop'):
            return True
        show_subscription_panel(chat_id, set())
        return update_id is not None


def handle_updates(state: dict, offset: int) -> int:
    updates = telegram("getUpdates", {"offset": offset, "timeout": 25}, timeout=30).get("result", [])
    TELEGRAM_POLL.update(state='running', last_success_epoch=time.time(), pause_until=0.0, last_error='')
    for update in updates:
        update_id = update["update_id"]
        for attempt in range(3):
            try:
                if storage.is_update_processed(DATABASE_FILE, update_id):
                    break
                atomically_processed = False
                try:
                    atomically_processed = handle_update(state, update, update_id)
                except (OSError, urllib.error.URLError, json.JSONDecodeError, TelegramAPIError) as error:
                    print(f"Ошибка обработки обновления Telegram {update_id}: {error}", flush=True)
                    if not (isinstance(error, TelegramAPIError) and error.error_code in (400, 403)):
                        if isinstance(error, TelegramAPIError) and error.error_code == 429 and error.retry_after:
                            TELEGRAM_POLL.update(state='paused', pause_until=time.time() + error.retry_after,
                                                 last_error=str(error))
                            time.sleep(error.retry_after)
                        elif isinstance(error, TelegramAPIError) and error.error_code >= 500:
                            time.sleep(2 + (time.monotonic() % 3))
                        return offset
                if not atomically_processed:
                    storage.mark_update_processed(DATABASE_FILE, update_id)
                set_storage_health()
                break
            except sqlite3.Error as error:
                set_storage_health(error)
                code = getattr(error, 'sqlite_errorcode', 0) & 0xff
                retryable = isinstance(error, sqlite3.OperationalError) and (
                    code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                    or str(error).lower() in ('database is locked', 'database table is locked', 'database is busy')
                )
                reason = 'временная блокировка' if retryable else 'ошибка, требующая проверки хранилища'
                print(f"SQLite при обработке Telegram {update_id}: {reason}: {error}", flush=True)
                if not retryable or attempt == 2:
                    # Do not acknowledge this update or any later update in the batch.
                    time.sleep(3)
                    return offset
                time.sleep(attempt + 1)
        offset = max(offset, update_id + 1)
    return offset


def main() -> None:
    global DATABASE_READY, OUTBOX_THREAD
    if not TOKEN:
        raise SystemExit("Задайте переменную окружения TELEGRAM_BOT_TOKEN с токеном Telegram-бота.")
    migration = storage.initialize_database(
        DATABASE_FILE,
        STATE_FILE,
        [f"{name}|{mode}" for name, modes in EXCURSIONS.items() for mode in modes],
        {route['status_key']: route['subscription_keys'] for route in catalog_booking_routes()},
    )
    DATABASE_READY = True
    set_storage_health()
    if migration is not None:
        print(
            "SQLite готова; перенесено: "
            f"пользователей {migration['users']}, подписок {migration['subscriptions']}, "
            f"статусов {migration['statuses']}.",
            flush=True,
        )
        if migration.get("backup_path"):
            print(f"Резервная копия старого файла состояния: {migration['backup_path']}", flush=True)
    remapped = storage.remap_subscription_keys(DATABASE_FILE, legacy_subscription_key_mapping())
    if remapped:
        print(f"Старые подписки перенесены на ключи каталога: {remapped}.", flush=True)
    try:
        configure_bot_commands()
    except (OSError, urllib.error.URLError, json.JSONDecodeError, TelegramAPIError) as error:
        print(f"Не удалось обновить список команд Telegram: {error}", flush=True)
        if isinstance(error, TelegramAPIError) and error.error_code in (401, 403):
            print("Проверьте TELEGRAM_BOT_TOKEN и права бота: настройка команд отклонена Telegram.", flush=True)
    state = load_state()
    start_status_server()
    if not STATUS_WEB_URL:
        print(
            "STATUS_WEB_URL не задан: пользователи не смогут выбрать подписки через Mini App. "
            "Настройте публичный адрес сайта и перезапустите бота.",
            flush=True,
        )
    initialize_fast_route_schedule(catalog_booking_routes())
    OUTBOX_THREAD = threading.Thread(
        target=notification_outbox_loop,
        name="notification-outbox",
        daemon=True,
    )
    OUTBOX_THREAD.start()
    threading.Thread(
        target=site_availability_supervisor,
        args=(state,),
        name="site-availability-supervisor",
        daemon=True,
    ).start()
    offset = 0
    while True:
        try:
            offset = handle_updates(state, offset)
        except (OSError, urllib.error.URLError, json.JSONDecodeError, TelegramAPIError) as error:
            print(f"Ошибка Telegram API: {error}", flush=True)
            pause = 30 if isinstance(error, TelegramAPIError) and error.error_code in (401, 403) else 3
            if isinstance(error, TelegramAPIError) and error.retry_after is not None:
                pause = error.retry_after
            poll_state = 'paused' if isinstance(error, TelegramAPIError) and error.error_code == 429 else 'error'
            TELEGRAM_POLL.update(state=poll_state, pause_until=time.time() + pause, last_error=str(error))
            if isinstance(error, TelegramAPIError) and error.error_code in (401, 403):
                print("Telegram отклонил авторизацию бота; проверьте TELEGRAM_BOT_TOKEN.", flush=True)
                time.sleep(30)
            elif isinstance(error, TelegramAPIError) and error.retry_after is not None:
                time.sleep(error.retry_after)
            elif isinstance(error, TelegramAPIError) and error.error_code >= 500:
                time.sleep(2 + (time.monotonic() % 3))
            else:
                time.sleep(3)


catalog_index(CATALOG)


if __name__ == "__main__":
    main()
