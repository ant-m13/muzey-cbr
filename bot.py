"""Telegram watcher for the Bank of Russia Museum excursion booking pages."""

from __future__ import annotations

import hashlib
import hmac
import html
import json
import os
import queue
import random
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from html.parser import HTMLParser
from pathlib import Path
from zoneinfo import ZoneInfo

import storage


MOSCOW = ZoneInfo("Europe/Moscow")
POLL_SECONDS = 30
SITE_REFRESH_SECONDS = 15 * 60
STATUS_STALE_SECONDS = SITE_REFRESH_SECONDS * 2
MONITORING_ERROR_NOTIFICATION_THRESHOLD = 3
WATCH_START = (10, 0)
WATCH_END = (18, 0)
BOT_DATA_DIR = Path(os.environ.get("BOT_DATA_DIR", Path(__file__).parent))
STATE_FILE = BOT_DATA_DIR / "state.json"
DATABASE_FILE = BOT_DATA_DIR / "bot.sqlite3"
STATUS_WEB_PORT = int(os.environ.get("STATUS_WEB_PORT", "8080"))
STATUS_WEB_FILE = Path(__file__).parent / "web" / "index.html"
SETTINGS_WEB_FILE = Path(__file__).parent / "web" / "settings.html"
CATALOG_BUNDLED_FILE = Path(__file__).parent / "catalog.json"
STATUS_WEB_URL = os.environ.get("STATUS_WEB_URL", "").strip().rstrip("/")
TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
ADMIN_IDS = {value.strip() for value in os.environ.get("TELEGRAM_ADMIN_IDS", "").split(",") if value.strip()}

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
STATUS_LOCK = threading.Lock()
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
SITE_ROUTE_QUEUE: queue.PriorityQueue = queue.PriorityQueue()
SITE_QUEUE_SEQUENCE = 0
SITE_QUEUE_WORKERS_STARTED = False
SITE_QUEUE_THREADS: list[threading.Thread] = []
OUTBOX_THREAD: threading.Thread | None = None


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
            return max(0, float(value)) if value is not None else None
        except (TypeError, ValueError):
            return None


def set_storage_health(error: Exception | None = None) -> None:
    with STORAGE_HEALTH_LOCK:
        STORAGE_HEALTH["ok"] = error is None
        STORAGE_HEALTH["last_error"] = str(error)[:1000] if error is not None else ""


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
    except (OSError, json.JSONDecodeError):
        return {"updated_at": "", "cities": []}
    if isinstance(catalog.get("cities"), list) and catalog["cities"]:
        return catalog
    return {"updated_at": "", "cities": []}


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
    routes = {}
    for entry in catalog_excursion_entries(catalog):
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


def selected_bot_urls() -> set[str]:
    subscriptions = storage.get_all_subscription_keys(DATABASE_FILE)
    return {
        route["url"]
        for route in catalog_booking_routes()
        if route["subscription_keys"] & subscriptions
    }


def load_state() -> dict:
    return {"statuses": storage.get_statuses(DATABASE_FILE)}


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
            payload = json.loads(response.read().decode("utf-8"))
        if not payload.get("ok", False):
            raise TelegramAPIError(
                method,
                int(payload.get("error_code", 500)),
                str(payload.get("description", "Неизвестная ошибка Telegram API")),
                payload.get("parameters"),
            )
        return payload
    except urllib.error.HTTPError as error:
        response_body = error.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(response_body)
        except (json.JSONDecodeError, AttributeError):
            payload = {}
        raise TelegramAPIError(
            method,
            int(payload.get("error_code", error.code)),
            str(payload.get("description") or error.reason),
            payload.get("parameters"),
        ) from error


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
) -> None:
    data = {
        "chat_id": chat_id,
        "rich_message": {"html": message_html},
    }
    if reply_markup:
        data["reply_markup"] = reply_markup
    telegram("sendRichMessage", data)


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


def configure_bot_commands() -> None:
    commands = [
        {"command": "start", "description": "Открыть настройки уведомлений"},
        {"command": "myid", "description": "Показать мой Telegram ID"},
        {"command": "settings", "description": "Настроить уведомления"},
        {"command": "status", "description": "Показать доступность и время проверки"},
        {"command": "stop", "description": "Выключить уведомления"},
    ]
    telegram("setMyCommands", {"commands": commands})
    admin_commands = commands + [{"command": "admin", "description": "Статистика бота"}]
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
        rows.append([{"text": "🌐 Открыть таблицу", "url": available_page_url()}])
    rows.append([{
        "text": "Сбои мониторинга: " + ("включены" if monitoring_errors_enabled else "выключены"),
        "callback_data": "monitoring-errors:" + ("off" if monitoring_errors_enabled else "on"),
    }])
    rows.append([{"text": "Выключить все уведомления", "callback_data": "p:none"}])
    rows.append([{"text": "Готово", "callback_data": "close"}])
    return {"inline_keyboard": rows}


def subscription_panel_text(subscriptions: set[str], monitoring_errors_enabled: bool = False) -> str:
    entries = catalog_excursion_entries()
    valid_subscriptions = {
        subscription_key(entry["key"], mode)
        for entry in entries
        for mode in entry["reservation_urls"]
    }
    subscriptions = subscriptions & valid_subscriptions
    selected_entries = {
        entry["key"]
        for entry in entries
        if any(subscription_key(entry["key"], mode) in subscriptions for mode in entry["reservation_urls"])
    }
    selected_cities = {
        entry["city_code"]
        for entry in entries
        if entry["key"] in selected_entries
    }
    if not subscriptions:
        summary = "Оповещения выключены"
    else:
        summary = (
            f"Выбрано экскурсий: <b>{len(selected_entries)}</b> · "
            f"городов: <b>{len(selected_cities)}</b> · типов записи: <b>{len(subscriptions)}</b>"
        )
    instructions = (
        "Нажмите «Настроить уведомления», чтобы выбрать город, экскурсии и тип записи. "
        "Подписки на разные города сохраняются одновременно."
        if STATUS_WEB_URL
        else "Настройка мини-приложения появится после задания STATUS_WEB_URL."
    )
    error_notifications = "включены" if monitoring_errors_enabled else "выключены"
    return (
        f"<b>Настройки уведомлений</b>\n{summary}\n"
        f"Оповещения о сбоях мониторинга: <b>{error_notifications}</b>\n\n{instructions}"
    )


def show_subscription_panel(chat_id: int, subscriptions: set[str]) -> None:
    monitoring_errors_enabled = storage.get_monitoring_error_notifications(DATABASE_FILE, chat_id)
    send_message(
        chat_id,
        subscription_panel_text(subscriptions, monitoring_errors_enabled),
        parse_mode="HTML",
        reply_markup=subscription_keyboard(subscriptions, monitoring_errors_enabled),
    )


def admin_panel_text() -> str:
    stats = storage.get_subscription_statistics(DATABASE_FILE)
    scheduler = scheduler_snapshot()
    heartbeat_age = (
        max(0, int(time.time() - scheduler["heartbeat_epoch"]))
        if scheduler["heartbeat_epoch"]
        else None
    )
    last_scan = (
        datetime.fromtimestamp(scheduler["last_scan_epoch"], MOSCOW).strftime("%d.%m %H:%M:%S МСК")
        if scheduler["last_scan_epoch"]
        else "не выполнялся"
    )
    sections = [
        "<b>Статистика подписок</b>",
        f"👤 Активных пользователей: <b>{stats['active_users']}</b>",
        f"🔔 Выбранных подписок: <b>{stats['subscription_count']}</b>",
        "<b>Планировщик проверок</b>",
        f"Состояние: <b>{html.escape(scheduler['state'])}</b> · heartbeat: "
        f"<b>{heartbeat_age if heartbeat_age is not None else 'нет'}</b> с назад",
        f"Проверок успешно: <b>{scheduler['successful_checks']}</b> · "
        f"ошибок: <b>{scheduler['failed_checks']}</b> · "
        f"перезапусков: <b>{scheduler['restart_count']}</b>",
        f"Последний обход: <b>{last_scan}</b>",
    ]
    if scheduler["last_error"]:
        sections.append(f"Последняя ошибка планировщика: {html.escape(scheduler['last_error'])}")
    by_city = {}
    for entry in catalog_excursion_entries():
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
    sections.append(f"🏙 Городов с подписками: <b>{len(by_city)}</b>")
    for city in sorted(by_city.values(), key=lambda item: item["name"].casefold()):
        sections.append(
            f"<b>{html.escape(city['name'])}</b> · экскурсий: {len(city['excursions'])}\n"
            f"👥 Группы: <b>{city['group']}</b> · 🧍 Индивидуально: <b>{city['individual']}</b>"
        )
    if not by_city:
        sections.append("Подписок пока нет.")
    return "\n\n".join(sections)


def show_admin_panel(chat_id: int) -> None:
    send_message(
        chat_id,
        admin_panel_text(),
        parse_mode="HTML",
        reply_markup={"inline_keyboard": [[{"text": "Обновить статистику", "callback_data": "admin:refresh"}]]},
    )


def edit_subscription_panel(chat_id: int, message_id: int, subscriptions: set[str]) -> None:
    monitoring_errors_enabled = storage.get_monitoring_error_notifications(DATABASE_FILE, chat_id)
    telegram("editMessageText", {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": subscription_panel_text(subscriptions, monitoring_errors_enabled),
        "parse_mode": "HTML",
        "reply_markup": subscription_keyboard(subscriptions, monitoring_errors_enabled),
    })


def handle_callback(state: dict, callback: dict) -> None:
    message = callback.get("message", {})
    chat_id = str(message.get("chat", {}).get("id", ""))
    if not chat_id or message.get("chat", {}).get("type") != "private":
        telegram("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Откройте настройки в личном чате с ботом."})
        return

    if callback.get("data") == "admin:refresh":
        if str(callback.get("from", {}).get("id", "")) not in ADMIN_IDS:
            telegram("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Нет доступа."})
            return
        telegram("answerCallbackQuery", {"callback_query_id": callback["id"]})
        telegram("editMessageText", {
            "chat_id": chat_id,
            "message_id": message["message_id"],
            "text": admin_panel_text(),
            "parse_mode": "HTML",
            "reply_markup": {"inline_keyboard": [[{"text": "Обновить статистику", "callback_data": "admin:refresh"}]]},
        })
        return

    data = callback.get("data", "")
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

    storage.ensure_user(DATABASE_FILE, chat_id)
    subscriptions = storage.get_subscriptions(DATABASE_FILE, chat_id)
    if data == "p:none":
        subscriptions = storage.set_subscriptions(DATABASE_FILE, chat_id, set())
    else:
        telegram("answerCallbackQuery", {"callback_query_id": callback["id"], "text": "Неизвестная команда."})
        return

    telegram("answerCallbackQuery", {"callback_query_id": callback["id"]})
    edit_subscription_panel(chat_id, message["message_id"], subscriptions)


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
    now = datetime.now(MOSCOW)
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
                    try:
                        seats = int(slot.get("seats") or 0)
                    except (TypeError, ValueError):
                        return "unknown", [], "Некорректное количество мест в расписании"
                    enabled_calendar = all(
                        level.get("disabledAll") is not True
                        for level in (month, week, day)
                    )
                    if seats <= 0 or slot.get("disabledSeats") is True or not enabled_calendar:
                        continue
                    if "dateTS" not in slot or not isinstance(slot.get("time"), str):
                        return "unknown", [], "В доступном сеансе отсутствует дата или время"
                    try:
                        date = datetime.fromtimestamp(float(slot["dateTS"]), MOSCOW)
                    except (OSError, OverflowError, TypeError, ValueError):
                        return "unknown", [], "Некорректная дата сеанса в расписании"
                    session_time = slot["time"].strip()
                    if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", session_time):
                        return "unknown", [], "Некорректное время сеанса в расписании"
                    session_datetime = datetime.combine(
                        date.date(), datetime.strptime(session_time, "%H:%M").time(), tzinfo=MOSCOW
                    )
                    if session_datetime <= now:
                        continue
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
                result["retry_after"] = max(0, float(error.headers.get("Retry-After", "0")))
            except (TypeError, ValueError):
                result["retry_after"] = 0
        return key, result


def status_cell(result: dict | None, url: str) -> str:
    if not result:
        return "⏳ Проверяется"
    if route_status_view(result)["stale"]:
        return "⚠️ Данные устарели"
    if result["state"] == "available":
        slots = "<br>".join(
            f'<a href="{html.escape(url, quote=True)}">'
            f'{html.escape(weekday_date_label(slot["date"]))} · {html.escape(slot["time"])} · '
            f'{slot["seats"]} {seat_word(slot["seats"])}</a>'
            for slot in result.get("slots", [])
        )
        return f"🟢 Есть места<br>{slots}"
    if result["state"] == "none":
        return "🔴 Мест нет"
    if result["state"] == "error":
        return "⚠️ Ошибка проверки"
    return "❔ Не распознано"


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


def latest_checked_label(statuses: dict, status_keys: set[str]) -> str:
    return city_coverage(statuses, status_keys)["time_range"]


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


def route_status_view(result: dict, booking_url: str = "") -> dict:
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
    is_stale = (
        attempt_epoch is not None and success_epoch is None
    ) or (
        success_epoch is not None and time.time() - success_epoch > STATUS_STALE_SECONDS
    )
    last_availability = result.get("last_availability")
    if last_availability is None and result.get("state") in ("available", "none"):
        last_availability = {"state": result["state"], "slots": result.get("slots", [])}
    return {
        "state": result.get("state", "unknown"),
        "slots": [] if is_stale else result.get("slots", []),
        "booking_url": booking_url,
        "last_attempt_at": result.get("last_attempt_at", result.get("checked_at", "")),
        "last_attempt_epoch": attempt_epoch,
        "actual_interval_seconds": result.get("actual_interval_seconds"),
        "expected_interval_seconds": result.get("expected_interval_seconds"),
        "last_success_at": result.get("last_success_at") or (
            result.get("checked_at", "") if success_epoch is not None else ""
        ),
        "last_success_epoch": success_epoch,
        "last_availability": last_availability,
        "error": result.get("error", result.get("detail", "")),
        "stale": is_stale,
    }


def city_coverage(statuses: dict, status_keys: set[str]) -> dict:
    checked = []
    problems = 0
    for key in status_keys:
        result = statuses.get(key, {})
        view = route_status_view(result)
        if view["last_attempt_epoch"] is not None:
            checked.append(view["last_attempt_epoch"])
        if not view["last_attempt_epoch"] or view["state"] in ("error", "unknown") or view["stale"]:
            problems += 1
    oldest = min(checked) if checked else None
    newest = max(checked) if checked else None
    time_range = "Проверка ещё не выполнялась"
    if oldest is not None and newest is not None:
        oldest_at = datetime.fromtimestamp(oldest, MOSCOW)
        newest_at = datetime.fromtimestamp(newest, MOSCOW)
        time_range = f"{oldest_at:%d.%m %H:%M}–{newest_at:%d.%m %H:%M} МСК"
    return {
        "checked_routes": len(checked),
        "total_routes": len(status_keys),
        "problem_routes": problems,
        "time_range": time_range,
    }


def status_checked_label(statuses: dict, subscriptions: set[str] | None) -> str:
    status_keys = {
        site_status_key(url, mode)
        for entry in catalog_excursion_entries()
        for mode, url in entry["reservation_urls"].items()
        if subscriptions is None or subscription_key(entry["key"], mode) in subscriptions
    }
    return latest_checked_label(statuses, status_keys)


def status_table(
    statuses: dict,
    subscriptions: set[str] | None = None,
    changed_subscriptions: set[str] | None = None,
) -> str:
    checked_label = html.escape(status_checked_label(statuses, subscriptions))
    rows = [
        "<h2>Экскурсии</h2>",
        f"<p>{checked_label}</p>",
        "<table bordered striped compact>",
        "<tr><th>Экскурсия</th><th>Группы</th><th>Индивидуально</th></tr>",
    ]
    last_city_code = None
    for entry in catalog_excursion_entries():
        group_key = subscription_key(entry["key"], "group")
        individual_key = subscription_key(entry["key"], "individual")
        show_group = "group" in entry["reservation_urls"] and (
            subscriptions is None or group_key in subscriptions
        )
        show_individual = "individual" in entry["reservation_urls"] and (
            subscriptions is None or individual_key in subscriptions
        )
        if changed_subscriptions is not None:
            show_group = show_group and group_key in changed_subscriptions
            show_individual = show_individual and individual_key in changed_subscriptions
        if not show_group and not show_individual:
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
        group_status = status_cell(
            statuses.get(site_status_key(group_url, "group")), group_url
        ) if show_group else (
            "Без изменений"
            if changed_subscriptions is not None and subscriptions is not None and group_key in subscriptions
            else "Не выбрано"
            if changed_subscriptions is None and subscriptions is not None and group_key not in subscriptions
            else "—"
        )
        individual_status = status_cell(
            statuses.get(site_status_key(individual_url, "individual")), individual_url
        ) if show_individual else (
            "Без изменений"
            if changed_subscriptions is not None and subscriptions is not None and individual_key in subscriptions
            else "Не выбрано"
            if changed_subscriptions is None and subscriptions is not None and individual_key not in subscriptions
            else "—"
        )
        rows.append(
            f"<tr><td>{title}</td><td>{group_status}</td><td>{individual_status}</td></tr>"
        )
    rows.append("</table>")
    return "\n".join(rows)


def web_city_status_payload(city: dict, statuses: dict, catalog_updated_at: str) -> dict:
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
            result = statuses.get(key, {}) if key else {}
            availability[mode] = (
                {**route_status_view(result, url), "state": "unmonitored", "slots": [], "stale": False}
                if city.get("suspended", False)
                else route_status_view(result, url)
                if key
                else route_status_view({"state": "no_route"}, url)
            )
        excursions.append({
            "id": item.get("id", ""),
            "name": item.get("name", ""),
            "description_url": description_url,
            "target_audience": item.get("target_audience", []),
            "duration": item.get("duration", ""),
            "availability": availability,
        })
    return {
        "city_code": city.get("code", ""),
        "city_name": city.get("name", ""),
        "excursion_count": city.get("excursion_count", 0),
        "suspended": city.get("suspended", False),
        "catalog_updated_at": catalog_updated_at,
        "monitored": bool(city_status_keys),
        "checked_at": latest_checked_label(statuses, city_status_keys),
        "coverage": city_coverage(statuses, city_status_keys),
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


def miniapp_catalog_payload(chat_id: str) -> dict:
    entries = catalog_excursion_entries()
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
    all_subscriptions, settings_version = storage.get_user_settings(DATABASE_FILE, chat_id)
    subscriptions = all_subscriptions & valid_subscriptions
    return {
        "cities": sorted(cities_by_code.values(), key=lambda city: city["name"].casefold()),
        "excursions": excursions,
        "subscriptions": sorted(subscriptions),
        "settings_version": settings_version,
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
    catalog_payload = miniapp_catalog_payload(chat_id)
    available = {
        subscription_key(excursion["key"], mode)
        for excursion in catalog_payload["excursions"]
        for mode in excursion["modes"]
    }
    if not selected.issubset(available):
        raise ValueError("В списке есть экскурсия или тип записи, которых нет в каталоге.")
    version = request_data.get("settings_version")
    if not isinstance(version, str) or not version:
        raise ValueError("Не указана версия настроек. Перечитайте данные.")
    all_subscriptions, _ = storage.get_user_settings(DATABASE_FILE, chat_id)
    selected.update(all_subscriptions - available)
    saved, updated_version = storage.save_user_settings(DATABASE_FILE, chat_id, selected, version)
    return {"ok": True, "subscriptions": sorted(saved), "settings_version": updated_version}


def web_status_payload(city_code: str | None = None) -> dict:
    statuses = storage.get_statuses(DATABASE_FILE)
    with CATALOG_LOCK:
        catalog = CATALOG
    cities = catalog.get("cities", [])
    if not city_code:
        city_code = "nizhniy-novgorod"
    city = next((item for item in cities if item.get("code") == city_code), None)
    if city is None:
        city = next((item for item in cities if item.get("code") == "nizhniy-novgorod"), None)
    if city is None:
        city = {"code": city_code, "name": "", "excursions": []}
    catalog_updated_at = format_catalog_updated_at(catalog)
    payload = web_city_status_payload(city, statuses, catalog_updated_at)
    return {
        "cities": [
            {
                "code": item.get("code", ""),
                "name": item.get("name", ""),
                "excursion_count": item.get("excursion_count", 0),
                "suspended": item.get("suspended", False),
            }
            for item in cities
        ],
        **payload,
    }


def web_all_status_payload() -> dict:
    statuses = storage.get_statuses(DATABASE_FILE)
    with CATALOG_LOCK:
        catalog = CATALOG
    cities = catalog.get("cities", [])
    catalog_updated_at = format_catalog_updated_at(catalog)
    city_payloads = [
        web_city_status_payload(city, statuses, catalog_updated_at)
        for city in cities
    ]
    status_keys = {
        site_status_key(url, mode)
        for city in cities
        if not city.get("suspended", False)
        for excursion in city.get("excursions", [])
        for mode, url in (excursion.get("reservation_urls") or {}).items()
        if mode in ("group", "individual") and url
    }
    coverage = city_coverage(statuses, status_keys)
    return {
        "catalog_updated_at": catalog_updated_at,
        "monitored": bool(status_keys),
        "checked_at": coverage["time_range"],
        "coverage": coverage,
        "cities": city_payloads,
    }


class StatusRequestHandler(BaseHTTPRequestHandler):
    def _send_json(self, status_code: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed_url = urllib.parse.urlsplit(self.path)
        path = parsed_url.path
        if path == "/healthz":
            self._send_json(200, {"ok": True})
            return
        if path == "/readyz":
            scheduler = scheduler_snapshot()
            heartbeat_age = (
                time.time() - scheduler["heartbeat_epoch"]
                if scheduler["heartbeat_epoch"]
                else None
            )
            database_ok = DATABASE_READY
            if database_ok:
                try:
                    storage.get_statuses(DATABASE_FILE)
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
            ready = database_ok and scheduler_ok and workers_ok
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
        if path == "/api/status":
            query = urllib.parse.parse_qs(parsed_url.query)
            if query.get("all", [""])[0] == "1":
                status_payload = web_all_status_payload()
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
        if path == "/favicon.svg":
            favicon_file = Path(__file__).parent / "web" / "favicon.svg"
            try:
                payload = favicon_file.read_bytes()
            except OSError:
                self.send_error(500, "Favicon is unavailable")
                return
            self.send_response(200)
            self.send_header("Content-Type", "image/svg+xml; charset=utf-8")
            self.send_header("Cache-Control", "public, max-age=86400")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        if path == "/settings":
            web_file = SETTINGS_WEB_FILE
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
    server = ThreadingHTTPServer(("0.0.0.0", STATUS_WEB_PORT), StatusRequestHandler)
    thread = threading.Thread(target=server.serve_forever, name="status-web", daemon=True)
    thread.start()
    print(f"Страница экскурсий запущена на порту {STATUS_WEB_PORT}.", flush=True)


def _check_site_route(
    route: dict,
    minimum_age_seconds: float,
    state: dict,
    expected_interval_seconds: int,
) -> str:
    url = route["url"]
    now = time.monotonic()
    with SITE_CHECK_LOCK:
        if url in SITE_IN_PROGRESS:
            return "skipped"
        last_checked = SITE_LAST_CHECKED.get(url)
        if last_checked is not None and now - last_checked < minimum_age_seconds:
            return "skipped"
        SITE_IN_PROGRESS.add(url)
        previous_attempt_epoch = SITE_LAST_ATTEMPT_EPOCH.get(url)

    try:
        status_name = route["status_key"].rsplit("|", 1)[0]
        attempt_epoch = time.time()
        attempt_at = datetime.fromtimestamp(attempt_epoch, MOSCOW).strftime("%d.%m.%Y %H:%M:%S")
        try:
            _, result = fetch_page(((status_name, route["mode"]), url))
        except Exception as error:
            result = {"state": "error", "detail": f"Ошибка проверки: {error}"}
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
        was_checked = previous_success_epoch is not None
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

        with STATUS_LOCK:
            updated_statuses = {**statuses, route["status_key"]: payload}

            def create_message(chat_id: str, selected: set[str]) -> dict:
                changed_subscriptions = selected & changed_keys
                return {
                    "method": "sendRichMessage",
                    "chat_id": chat_id,
                    "message": status_table(updated_statuses, selected, changed_subscriptions),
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
                    error_event_id,
                    create_error_message,
                    admin_messages,
                )
            except Exception as error:
                set_storage_health(error)
                raise
            statuses[route["status_key"]] = payload
            set_storage_health()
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


def _site_queue_worker() -> None:
    while True:
        priority, sequence, route, minimum_age_seconds, expected_interval_seconds, state = SITE_ROUTE_QUEUE.get()
        with SITE_CHECK_LOCK:
            if SITE_SCHEDULED.get(route["url"]) != (priority, sequence):
                SITE_ROUTE_QUEUE.task_done()
                continue
        try:
            result = _check_site_route(route, minimum_age_seconds, state, expected_interval_seconds)
            if result not in ("skipped",):
                record_scheduler_scan(int(result in ("available", "none")), int(result in ("error", "unknown")))
        except Exception as error:
            print(f"Ошибка проверки страницы записи {route['url']}: {error}", flush=True)
        finally:
            with SITE_CHECK_LOCK:
                if SITE_SCHEDULED.get(route["url"]) == (priority, sequence):
                    SITE_SCHEDULED.pop(route["url"], None)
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
            scheduled = SITE_SCHEDULED.get(url)
            if scheduled and scheduled[0] <= priority:
                continue
            SITE_QUEUE_SEQUENCE += 1
            SITE_SCHEDULED[url] = (priority, SITE_QUEUE_SEQUENCE)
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


def notification_outbox_loop() -> None:
    while True:
        notification = None
        try:
            notification = storage.claim_notification(DATABASE_FILE, time.time())
            if notification is None:
                time.sleep(1)
                continue
            message = notification["payload"]
            if message["method"] == "sendMessage":
                send_message(message["chat_id"], message["message"])
            else:
                send_rich_message(message["chat_id"], message["message"])
            storage.finish_notification(DATABASE_FILE, notification["id"])
        except Exception as error:
            if notification is not None:
                try:
                    if isinstance(error, TelegramAPIError) and error.error_code == 403:
                        storage.finish_notification(DATABASE_FILE, notification["id"])
                        print(f"Telegram заблокирован пользователем {notification['chat_id']}; уведомление снято.", flush=True)
                        continue
                    storage.retry_notification(
                        DATABASE_FILE,
                        notification["id"],
                        notification["attempts"],
                        str(error),
                        error.retry_after if isinstance(error, TelegramAPIError) and error.error_code == 429 else None,
                    )
                    print(
                        f"Не удалось отправить уведомление пользователю {notification['chat_id']}; "
                        f"повтор запланирован: {error}",
                        flush=True,
                    )
                except Exception as retry_error:
                    print(f"Не удалось запланировать повтор доставки: {retry_error}", flush=True)
                    time.sleep(3)
            else:
                print(f"Ошибка обработчика очереди уведомлений: {error}", flush=True)
                time.sleep(3)


def site_availability_loop(state: dict) -> None:
    routes = catalog_booking_routes()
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
        checked_epoch = saved_statuses.get(route["status_key"], {}).get("checked_epoch")
        try:
            age = max(0, now_epoch - float(checked_epoch))
        except (TypeError, ValueError):
            continue
        with SITE_CHECK_LOCK:
            SITE_LAST_CHECKED[route["url"]] = now_monotonic - age

    print(f"Проверка сайта запущена: {len(routes)} уникальных страниц записи.", flush=True)
    _start_site_queue_workers()
    update_scheduler(state="running", heartbeat_epoch=time.time(), last_error="")
    next_full_scan = 0.0
    next_fast_scan = 0.0
    while True:
        _start_site_queue_workers()
        update_scheduler(heartbeat_epoch=time.time())
        now = time.monotonic()
        watch_time = is_watch_time(datetime.now(MOSCOW))
        if now >= next_full_scan:
            selected_urls = selected_bot_urls() if watch_time else set()
            full_routes = [route for route in routes if route["url"] not in selected_urls]
            _schedule_site_routes(full_routes, state, 10, SITE_REFRESH_SECONDS, 1)
            next_full_scan = now + SITE_REFRESH_SECONDS
        if watch_time and now >= next_fast_scan:
            selected_keys = storage.get_all_subscription_keys(DATABASE_FILE)
            fast_routes = [route for route in routes if route["subscription_keys"] & selected_keys]
            _schedule_site_routes(fast_routes, state, POLL_SECONDS - 5, POLL_SECONDS, 0)
            next_fast_scan = now + POLL_SECONDS
        elif not watch_time:
            next_fast_scan = 0.0
        time.sleep(1)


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
    return opening <= now <= closing


def handle_update(state: dict, update: dict) -> None:
    callback = update.get("callback_query")
    if callback:
        handle_callback(state, callback)
        return
    message = update.get("message", {})
    text = message.get("text", "").strip().split("@", 1)[0].split()
    if not text:
        return
    chat_id = message["chat"]["id"]
    chat_key = str(chat_id)
    command = text[0].lower()
    if message["chat"].get("type") != "private":
        send_message(chat_id, "Настраивать уведомления можно в личном чате с ботом.")
    elif command == "/myid":
        user_id = message.get("from", {}).get("id", "не удалось определить")
        send_message(chat_id, f"Ваш Telegram ID: {user_id}")
    elif command == "/start":
        storage.ensure_user(DATABASE_FILE, chat_key)
        subscriptions = storage.get_subscriptions(DATABASE_FILE, chat_key)
        send_message(
            chat_id,
            "Быстрые команды доступны на клавиатуре ниже.",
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
            send_rich_message(
                chat_id,
                status_table(statuses, selected),
            )
        else:
            send_message(chat_id, "Уведомления сейчас выключены. Настроить: /settings")
    elif command == "/admin":
        if str(message.get("from", {}).get("id", "")) in ADMIN_IDS:
            show_admin_panel(chat_id)
        else:
            send_message(chat_id, "Команда доступна только администратору бота.")
    elif command in ("/stop", "/unsubscribe"):
        storage.set_subscriptions(DATABASE_FILE, chat_key, set())
        show_subscription_panel(chat_id, set())


def handle_updates(state: dict, offset: int) -> int:
    updates = telegram("getUpdates", {"offset": offset, "timeout": 25}, timeout=30).get("result", [])
    for update in updates:
        update_id = update["update_id"]
        if storage.is_update_processed(DATABASE_FILE, update_id):
            offset = max(offset, update_id + 1)
            continue
        try:
            handle_update(state, update)
            storage.mark_update_processed(DATABASE_FILE, update_id)
        except (OSError, urllib.error.URLError, json.JSONDecodeError, TelegramAPIError) as error:
            print(f"Ошибка обработки обновления Telegram {update_id}: {error}", flush=True)
            if isinstance(error, TelegramAPIError) and error.error_code in (400, 403):
                storage.mark_update_processed(DATABASE_FILE, update_id)
                offset = max(offset, update_id + 1)
                continue
            if isinstance(error, TelegramAPIError) and error.error_code == 429 and error.retry_after:
                time.sleep(error.retry_after)
            elif isinstance(error, TelegramAPIError) and error.error_code >= 500:
                time.sleep(2 + (time.monotonic() % 3))
            break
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
            if isinstance(error, TelegramAPIError) and error.error_code in (401, 403):
                print("Telegram отклонил авторизацию бота; проверьте TELEGRAM_BOT_TOKEN.", flush=True)
                time.sleep(30)
            elif isinstance(error, TelegramAPIError) and error.retry_after is not None:
                time.sleep(error.retry_after)
            elif isinstance(error, TelegramAPIError) and error.error_code >= 500:
                time.sleep(2 + (time.monotonic() % 3))
            else:
                time.sleep(3)


if __name__ == "__main__":
    main()
