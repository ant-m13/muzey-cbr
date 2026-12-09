"""Telegram watcher for the Bank of Russia Museum excursion booking pages."""

from __future__ import annotations

import concurrent.futures
import hashlib
import html
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from zoneinfo import ZoneInfo

import storage


MOSCOW = ZoneInfo("Europe/Moscow")
POLL_SECONDS = 30
QUIET_POLL_SECONDS = 15 * 60
SITE_REFRESH_SECONDS = 15 * 60
WATCH_START = (10, 0)
WATCH_END = (18, 0)
BOT_DATA_DIR = Path(os.environ.get("BOT_DATA_DIR", Path(__file__).parent))
STATE_FILE = BOT_DATA_DIR / "state.json"
DATABASE_FILE = BOT_DATA_DIR / "bot.sqlite3"
STATUS_WEB_PORT = int(os.environ.get("STATUS_WEB_PORT", "8080"))
STATUS_WEB_FILE = Path(__file__).parent / "web" / "index.html"
CATALOG_BUNDLED_FILE = Path(__file__).parent / "catalog.json"
STATUS_WEB_URL = os.environ.get("STATUS_WEB_URL", "").strip().rstrip("/")
TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
ADMIN_IDS = {value.strip() for value in os.environ.get("TELEGRAM_ADMIN_IDS", "").split(",") if value.strip()}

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
SITE_IN_PROGRESS: set[str] = set()
SITE_LAST_CHECKED: dict[str, float] = {}


def load_catalog_snapshot() -> dict:
    try:
        catalog = json.loads(CATALOG_BUNDLED_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"updated_at": "", "cities": []}
    if isinstance(catalog.get("cities"), list) and catalog["cities"]:
        return catalog
    return {"updated_at": "", "cities": []}


CATALOG = load_catalog_snapshot()


def site_status_key(url: str, mode: str) -> str:
    route_hash = hashlib.sha256(url.encode("utf-8")).hexdigest()
    return f"site:{route_hash}|{mode}"


def catalog_booking_routes(catalog: dict | None = None) -> list[dict]:
    if catalog is None:
        with CATALOG_LOCK:
            catalog = CATALOG
    routes = {}
    for city in catalog.get("cities", []):
        if city.get("suspended"):
            continue
        for excursion in city.get("excursions", []):
            for mode, url in (excursion.get("reservation_urls") or {}).items():
                if mode not in ("group", "individual") or not url:
                    continue
                parsed_url = urllib.parse.urlsplit(url)
                if parsed_url.scheme != "https" or parsed_url.netloc != "museum.cbr.ru":
                    continue
                if not re.search(rf"/reservation-{mode}/?$", parsed_url.path):
                    continue
                routes.setdefault(url, {
                    "url": url,
                    "mode": mode,
                    "status_key": site_status_key(url, mode),
                })
    return list(routes.values())


def selected_bot_urls() -> set[str]:
    subscriptions = storage.get_all_subscription_keys(DATABASE_FILE)
    return {
        url
        for name, modes in EXCURSIONS.items()
        for mode, url in modes.items()
        if f"{name}|{mode}" in subscriptions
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
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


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


def subscription_keyboard(subscriptions: set[str]) -> dict:
    all_keys = {f"{name}|{mode}" for name, modes in EXCURSIONS.items() for mode in modes}
    group_keys = {f"{name}|group" for name in EXCURSIONS}
    individual_keys = {f"{name}|individual" for name in EXCURSIONS}
    rows = [
        [
            {"text": f"{'✅ ' if all_keys.issubset(subscriptions) else ''}Все 12", "callback_data": "p:all"},
            {"text": f"{'✅ ' if group_keys.issubset(subscriptions) else ''}Только группы", "callback_data": "p:group"},
        ],
        [
            {"text": f"{'✅ ' if individual_keys.issubset(subscriptions) else ''}Только индивидуальные", "callback_data": "p:individual"},
            {"text": "Выключить все", "callback_data": "p:none"},
        ],
    ]
    for index, name in enumerate(EXCURSIONS):
        group_key = f"{name}|group"
        individual_key = f"{name}|individual"
        group_mark = "✅" if group_key in subscriptions else "▫️"
        individual_mark = "✅" if individual_key in subscriptions else "▫️"
        rows.append([
            {"text": f"{index + 1}. Группы {group_mark}", "callback_data": f"t:{index}:g"},
            {"text": f"Индив. {individual_mark}", "callback_data": f"t:{index}:i"},
        ])
    if STATUS_WEB_URL:
        rows.append([{"text": "🌐 Открыть таблицу", "url": available_page_url()}])
    rows.append([{"text": "Готово", "callback_data": "close"}])
    return {"inline_keyboard": rows}


def subscription_panel_text(subscriptions: set[str]) -> str:
    selected_count = len(subscriptions)
    if selected_count == 0:
        summary = "Уведомления выключены"
    elif selected_count == 12:
        summary = "Включены все уведомления"
    else:
        summary = f"Включено: {selected_count} из 12"
    excursion_list = []
    for index, (name, modes) in enumerate(EXCURSIONS.items(), start=1):
        description_url = re.sub(r"/reservation-(?:individual|group)/$", "/", modes["individual"])
        excursion_list.append(
            f'{index}. <a href="{html.escape(description_url, quote=True)}">{html.escape(name)}</a>'
        )
    excursion_list = "\n".join(excursion_list)
    return (
        "<b>Настройка уведомлений</b>\n"
        f"{summary}\n\n"
        f"{excursion_list}\n\n"
        "Переключатели ниже: для каждой экскурсии отдельно включаются групповые и индивидуальные уведомления. "
        "Выбор сохраняется сразу."
    )


def show_subscription_panel(chat_id: int, subscriptions: set[str]) -> None:
    send_message(
        chat_id,
        subscription_panel_text(subscriptions),
        parse_mode="HTML",
        reply_markup=subscription_keyboard(subscriptions),
    )


def admin_panel_text() -> str:
    stats = storage.get_subscription_statistics(DATABASE_FILE)
    sections = [
        "<b>Статистика подписок</b>",
        f"👤 Активных пользователей: <b>{stats['active_users']}</b>",
        f"🔔 Выбранных подписок: <b>{stats['subscription_count']}</b>",
    ]
    for index, (name, modes) in enumerate(EXCURSIONS.items(), start=1):
        group_count = stats["by_excursion_mode"].get((name, "group"), 0)
        individual_count = stats["by_excursion_mode"].get((name, "individual"), 0)
        description_url = re.sub(r"/reservation-(?:individual|group)/$", "/", modes["individual"])
        title = f'<a href="{html.escape(description_url, quote=True)}"><b>{index}. {html.escape(name)}</b></a>'
        sections.append(
            f"{title}\n"
            f"👥 Групповые: <b>{group_count}</b> · 🧍 Индивидуальные: <b>{individual_count}</b>"
        )
    return "\n\n".join(sections)


def show_admin_panel(chat_id: int) -> None:
    send_message(
        chat_id,
        admin_panel_text(),
        parse_mode="HTML",
        reply_markup={"inline_keyboard": [[{"text": "Обновить статистику", "callback_data": "admin:refresh"}]]},
    )


def edit_subscription_panel(chat_id: int, message_id: int, subscriptions: set[str]) -> None:
    telegram("editMessageText", {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": subscription_panel_text(subscriptions),
        "parse_mode": "HTML",
        "reply_markup": subscription_keyboard(subscriptions),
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

    storage.ensure_user(DATABASE_FILE, chat_id)
    subscriptions = storage.get_subscriptions(DATABASE_FILE, chat_id)
    data = callback.get("data", "")
    if data == "p:all":
        subscriptions = {f"{name}|{mode}" for name, modes in EXCURSIONS.items() for mode in modes}
        subscriptions = storage.set_subscriptions(DATABASE_FILE, chat_id, subscriptions)
    elif data == "p:group":
        subscriptions = {f"{name}|group" for name in EXCURSIONS}
        subscriptions = storage.set_subscriptions(DATABASE_FILE, chat_id, subscriptions)
    elif data == "p:individual":
        subscriptions = {f"{name}|individual" for name in EXCURSIONS}
        subscriptions = storage.set_subscriptions(DATABASE_FILE, chat_id, subscriptions)
    elif data == "p:none":
        subscriptions = storage.set_subscriptions(DATABASE_FILE, chat_id, set())
    elif data.startswith("t:"):
        _, index, short_mode = data.split(":")
        name = list(EXCURSIONS)[int(index)]
        key = f"{name}|{'group' if short_mode == 'g' else 'individual'}"
        subscriptions = storage.toggle_subscription(DATABASE_FILE, chat_id, key)
    elif data == "close":
        telegram("answerCallbackQuery", {"callback_query_id": callback["id"]})
        telegram("editMessageText", {
            "chat_id": chat_id,
            "message_id": message["message_id"],
            "text": "Настройки сохранены. Изменить их можно командой /settings.",
        })
        return

    telegram("answerCallbackQuery", {"callback_query_id": callback["id"]})
    edit_subscription_panel(chat_id, message["message_id"], subscriptions)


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
        plain = html.unescape(re.sub(r"<[^>]+>", " ", raw))
        plain = re.sub(r"\s+", " ", plain).strip()
        normalized_plain = "".join(plain.casefold().split())
        normalized_no_slots = "".join(NO_SLOTS.casefold().split())
        if normalized_no_slots in normalized_plain:
            return key, {"state": "none", "detail": "Нет доступного времени"}

        schedule_match = re.search(r':schedule="(.*?)"(?=\s+:[\w-]+=)', raw, re.DOTALL)
        if schedule_match:
            schedule = json.loads(html.unescape(schedule_match.group(1)))
            slots = []
            for month in schedule:
                for week in month.get("weeks", []):
                    for day in week.get("days", []):
                        for slot in day.get("times", []):
                            seats = int(slot.get("seats") or 0)
                            enabled_calendar = all(
                                level.get("disabledAll") is not True
                                for level in (month, week, day)
                            )
                            if (
                                seats > 0
                                and slot.get("disabledSeats") is not True
                                and enabled_calendar
                            ):
                                date = datetime.fromtimestamp(slot["dateTS"], MOSCOW)
                                slots.append({
                                    "date": date.strftime("%d.%m.%Y"),
                                    "time": slot.get("time", ""),
                                    "seats": seats,
                                })
            if slots:
                return key, {"state": "available", "slots": slots}
            return key, {"state": "none", "detail": "Нет доступного времени"}

        if "<reservation-form" in raw and ":excursion=" in raw:
            return key, {"state": "none", "detail": "Нет доступного времени"}
        if response.getcode() == 200 and "museum.cbr.ru" in response.url:
            return key, {"state": "unknown", "detail": "Формат статуса пока не распознан"}
        return key, {"state": "error", "detail": f"Неожиданный ответ HTTP {response.getcode()}"}
    except (
        OSError,
        urllib.error.URLError,
        TimeoutError,
        json.JSONDecodeError,
        KeyError,
        TypeError,
        ValueError,
    ) as error:
        return key, {"state": "error", "detail": f"Ошибка запроса: {error}"}


def status_cell(result: dict | None, url: str) -> str:
    if not result:
        return "⏳ Проверяется"
    if result["state"] == "available":
        slots = "<br>".join(
            f'<a href="{html.escape(url, quote=True)}">'
            f'{html.escape(slot["date"])} · {html.escape(slot["time"])} · '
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


def status_checked_label(statuses: dict, subscriptions: set[str] | None) -> str:
    keys = list(subscriptions) if subscriptions is not None else [
        f"{name}|{mode}"
        for name, modes in EXCURSIONS.items()
        for mode in modes
    ]
    checked_at = [statuses[key].get("checked_at", "") for key in keys if key in statuses]
    dated_checks = []
    time_only_checks = []
    for value in checked_at:
        try:
            dated_checks.append(datetime.strptime(value, "%d.%m.%Y %H:%M:%S"))
        except (TypeError, ValueError):
            if re.fullmatch(r"\d{2}:\d{2}:\d{2}", value or ""):
                time_only_checks.append(value)
    if dated_checks:
        latest = max(dated_checks)
        return f"Проверено {latest:%d.%m %H:%M:%S}"
    if time_only_checks:
        return f"Проверено в {max(time_only_checks)}"
    return "Проверка ещё не выполнялась"


def status_table(statuses: dict, subscriptions: set[str] | None = None) -> str:
    checked_label = html.escape(status_checked_label(statuses, subscriptions))
    rows = [
        "<h2>Экскурсии</h2>",
        f"<p>{checked_label}</p>",
        "<table bordered striped compact>",
        "<tr><th>Экскурсия</th><th>Группы</th><th>Индивидуально</th></tr>",
    ]
    for name, modes in EXCURSIONS.items():
        group_key = f"{name}|group"
        individual_key = f"{name}|individual"
        show_group = subscriptions is None or group_key in subscriptions
        show_individual = subscriptions is None or individual_key in subscriptions
        if not (show_group or show_individual):
            continue
        description_url = re.sub(r"/reservation-(?:individual|group)/$", "/", modes["individual"])
        title = (
            f'<a href="{html.escape(description_url, quote=True)}">'
            f'{html.escape(name)}</a>'
        )
        group_status = (
            status_cell(statuses.get(group_key), modes["group"])
            if show_group
            else "Не выбрано"
        )
        individual_status = (
            status_cell(statuses.get(individual_key), modes["individual"])
            if show_individual
            else "Не выбрано"
        )
        rows.append(f"<tr><td>{title}</td><td>{group_status}</td><td>{individual_status}</td></tr>")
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
            if key:
                city_status_keys.add(key)
            result = statuses.get(key, {}) if key else {}
            availability[mode] = {
                "state": result.get("state", "unknown") if key else "no_route",
                "slots": result.get("slots", []),
                "booking_url": url,
            }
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
        "checked_at": status_checked_label(statuses, city_status_keys),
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
        for excursion in city.get("excursions", [])
        for mode, url in (excursion.get("reservation_urls") or {}).items()
        if mode in ("group", "individual") and url
    }
    return {
        "catalog_updated_at": catalog_updated_at,
        "monitored": bool(status_keys),
        "checked_at": status_checked_label(statuses, status_keys),
        "cities": city_payloads,
    }


class StatusRequestHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        parsed_url = urllib.parse.urlsplit(self.path)
        path = parsed_url.path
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
        if path in ("/", "/index.html"):
            try:
                payload = STATUS_WEB_FILE.read_bytes()
            except OSError:
                self.send_error(500, "Status page is unavailable")
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        self.send_error(404)


def start_status_server() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", STATUS_WEB_PORT), StatusRequestHandler)
    thread = threading.Thread(target=server.serve_forever, name="status-web", daemon=True)
    thread.start()
    print(f"Страница экскурсий запущена на порту {STATUS_WEB_PORT}.", flush=True)


def check_all(state: dict, selected_only: bool = False) -> None:
    selected_keys = storage.get_all_subscription_keys(DATABASE_FILE) if selected_only else set()
    pages_by_url: dict[str, list[tuple[str, str]]] = {}
    for name, modes in EXCURSIONS.items():
        for mode, url in modes.items():
            key = f"{name}|{mode}"
            if selected_only and key not in selected_keys:
                continue
            pages_by_url.setdefault(url, []).append((name, mode))
    if not pages_by_url:
        return

    representatives = [
        ((keys[0][0], keys[0][1]), url)
        for url, keys in pages_by_url.items()
    ]
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, len(representatives))) as pool:
        fetched = dict(pool.map(fetch_page, representatives))

    previous = state.setdefault("statuses", {})
    now = datetime.now(MOSCOW).strftime("%d.%m.%Y %H:%M:%S")
    checked_epoch = time.time()
    changed_keys = set()
    status_updates = {}
    for url, keys in pages_by_url.items():
        result = fetched[keys[0]]
        payload = {**result, "checked_at": now, "checked_epoch": checked_epoch}
        for name, mode in keys:
            key = f"{name}|{mode}"
            old_result = previous.get(key, {})
            old = old_result.get("state")
            current = result["state"]
            availability_changed = current == "available" and result.get("slots") != old_result.get("slots")
            if current != old or availability_changed:
                changed_keys.add(key)
            previous[key] = payload
            status_updates[key] = payload
        mode = keys[0][1]
        site_key = site_status_key(url, mode)
        previous[site_key] = payload
        status_updates[site_key] = payload
        with SITE_CHECK_LOCK:
            SITE_LAST_CHECKED[url] = time.monotonic()

    subscribers = storage.get_subscribers_for_keys(DATABASE_FILE, changed_keys)
    for chat_id, selected_list in subscribers.items():
        selected = set(selected_list)
        changed_subscriptions = selected & changed_keys
        if changed_subscriptions:
            send_rich_message(
                chat_id,
                status_table(previous, selected),
            )
    storage.save_statuses(DATABASE_FILE, status_updates)


def _check_site_route(route: dict, minimum_age_seconds: float) -> str:
    url = route["url"]
    now = time.monotonic()
    with SITE_CHECK_LOCK:
        if url in SITE_IN_PROGRESS:
            return "skipped"
        last_checked = SITE_LAST_CHECKED.get(url)
        if last_checked is not None and now - last_checked < minimum_age_seconds:
            return "skipped"
        SITE_IN_PROGRESS.add(url)

    try:
        status_name = route["status_key"].rsplit("|", 1)[0]
        _, result = fetch_page(((status_name, route["mode"]), url))
        payload = {
            **result,
            "checked_at": datetime.now(MOSCOW).strftime("%d.%m.%Y %H:%M:%S"),
            "checked_epoch": time.time(),
        }
        storage.save_statuses(DATABASE_FILE, {route["status_key"]: payload})
        with SITE_CHECK_LOCK:
            SITE_LAST_CHECKED[url] = time.monotonic()
        return result["state"]
    except Exception as error:
        print(f"Не удалось обновить страницу записи {url}: {error}", flush=True)
        return "error"
    finally:
        with SITE_CHECK_LOCK:
            SITE_IN_PROGRESS.discard(url)


def _run_full_site_scan(routes: list[dict], scan_running: threading.Event) -> None:
    started = time.monotonic()
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda route: _check_site_route(route, 10), routes))
        available = sum(result == "available" for result in results)
        errors = sum(result == "error" for result in results)
        checked = sum(result != "skipped" for result in results)
        print(
            f"Сайт: проверены страницы записи {checked}/{len(routes)}, доступные: {available}, "
            f"ошибки: {errors}; заняло {int(time.monotonic() - started)} с.",
            flush=True,
        )
    finally:
        scan_running.clear()


def site_availability_loop() -> None:
    routes = catalog_booking_routes()
    if not routes:
        print("Проверка сайта: в catalog.json нет ссылок на страницы записи.", flush=True)
        return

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
    scan_running = threading.Event()
    next_full_scan = 0.0
    while True:
        now = time.monotonic()
        if now >= next_full_scan and not scan_running.is_set():
            watch_time = is_watch_time(datetime.now(MOSCOW))
            bot_urls = selected_bot_urls() if watch_time else {
                url for modes in EXCURSIONS.values() for url in modes.values()
            }
            full_routes = [route for route in routes if route["url"] not in bot_urls]
            scan_running.set()
            threading.Thread(
                target=_run_full_site_scan,
                args=(full_routes, scan_running),
                name="site-availability-scan",
                daemon=True,
            ).start()
            next_full_scan = now + SITE_REFRESH_SECONDS
        time.sleep(1)


def second_tuesday(year: int, month: int) -> datetime:
    first = datetime(year, month, 1, tzinfo=MOSCOW)
    days_until_tuesday = (1 - first.weekday()) % 7
    return first + timedelta(days=days_until_tuesday + 7)


def is_watch_time(now: datetime) -> bool:
    opening = second_tuesday(now.year, now.month).replace(hour=WATCH_START[0], minute=WATCH_START[1])
    closing = opening.replace(hour=WATCH_END[0], minute=WATCH_END[1])
    return opening <= now <= closing


def handle_updates(state: dict, offset: int) -> int:
    updates = telegram("getUpdates", {"offset": offset, "timeout": 1}, timeout=5).get("result", [])
    for update in updates:
        offset = max(offset, update["update_id"] + 1)
        callback = update.get("callback_query")
        if callback:
            handle_callback(state, callback)
            continue
        message = update.get("message", {})
        text = message.get("text", "").strip().split("@", 1)[0].split()
        if not text:
            continue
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
            statuses = state.get("statuses", {})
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
    return offset


def main() -> None:
    if not TOKEN:
        raise SystemExit("Задайте переменную окружения TELEGRAM_BOT_TOKEN с токеном Telegram-бота.")
    migration = storage.initialize_database(
        DATABASE_FILE,
        STATE_FILE,
        [f"{name}|{mode}" for name, modes in EXCURSIONS.items() for mode in modes],
    )
    if migration is not None:
        print(
            "SQLite готова; перенесено: "
            f"пользователей {migration['users']}, подписок {migration['subscriptions']}, "
            f"статусов {migration['statuses']}.",
            flush=True,
        )
        if migration.get("backup_path"):
            print(f"Резервная копия старого файла состояния: {migration['backup_path']}", flush=True)
    try:
        configure_bot_commands()
    except (OSError, urllib.error.URLError, json.JSONDecodeError) as error:
        print(f"Не удалось обновить список команд Telegram: {error}", flush=True)
    state = load_state()
    start_status_server()
    threading.Thread(target=site_availability_loop, name="site-availability", daemon=True).start()
    offset = 0
    last_check = 0.0
    while True:
        try:
            offset = handle_updates(state, offset)
        except (OSError, urllib.error.URLError, json.JSONDecodeError) as error:
            print(f"Ошибка Telegram API: {error}", flush=True)
            time.sleep(3)
        now = datetime.now(MOSCOW)
        watch_time = is_watch_time(now)
        poll_seconds = POLL_SECONDS if watch_time else QUIET_POLL_SECONDS
        if time.monotonic() - last_check >= poll_seconds:
            check_all(state, selected_only=watch_time)
            last_check = time.monotonic()


if __name__ == "__main__":
    main()
