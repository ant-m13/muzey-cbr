"""Fetch the public city and excursion catalog from museum.cbr.ru."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import shutil
import tempfile
import time
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode, urljoin, urlsplit
from urllib.request import Request, urlopen


@contextlib.contextmanager
def _publication_lock(artifacts: list[tuple[Path, bytes]]):
    destinations = sorted({os.path.normcase(str(path.resolve())) for path, _ in artifacts})
    with contextlib.ExitStack() as locks:
        for destination in destinations:
            lock_id = hashlib.sha256(str(destination).encode('utf-8')).hexdigest()[:20]
            lock_path = Path(destination).parent / f'.catalog-publish-{lock_id}.lock'
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            locks.enter_context(_lock_file(lock_path))
        yield


@contextlib.contextmanager
def _lock_file(lock_path: Path):
    with lock_path.open('a+b') as lock_file:
        if os.name == 'nt':
            import msvcrt
            lock_file.seek(0, os.SEEK_END)
            if lock_file.tell() == 0:
                lock_file.write(b'0')
                lock_file.flush()
            while True:
                try:
                    lock_file.seek(0)
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    time.sleep(0.05)
            try:
                yield
            finally:
                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


SOURCE_URL = "https://museum.cbr.ru/excursions/"
USER_AGENT = "ExcursionsCBR-NN-Bot/1.0 (public excursion catalog refresh)"
REQUEST_TIMEOUT = 20
BRANCH_DELAY_SECONDS = 0.5
DETAIL_DELAY_SECONDS = 0.25


class CatalogPageParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.cities: list[dict] = []
        self.excursions: list[dict] = []
        self.reservation_urls: dict[str, str] = {}
        self.source_html = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        if tag == "city-select" and attributes.get(":cities-data"):
            self.cities = json.loads(attributes[":cities-data"] or "[]")
        elif tag == "excursions-list" and attributes.get(":items"):
            self.excursions = json.loads(attributes[":items"] or "[]")
        elif tag == "a":
            href = attributes.get("href") or ""
            match = re.search(r"/reservation-(group|individual)/?$", urlsplit(href).path)
            if match:
                self.reservation_urls[match.group(1)] = urljoin(SOURCE_URL, href)


class LegacyExcursionsParser(HTMLParser):
    def __init__(self, branch_code: str) -> None:
        super().__init__(convert_charrefs=True)
        self.branch_code = branch_code
        self.excursions: list[dict] = []
        self.current: dict | None = None
        self.div_depth = 0
        self.info_depth: int | None = None
        self.capture: str | None = None
        self.capture_text: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        classes = set((attributes.get("class") or "").split())
        if tag == "div" and "branch-events__item" in classes:
            self.current = {"name_parts": [], "info_spans": [], "reservation_urls": {}}
            self.div_depth = 1
            self.info_depth = None
            return
        if self.current is None:
            return
        if tag == "div":
            self.div_depth += 1
            if "branch-events__item-info" in classes:
                self.info_depth = self.div_depth
        elif tag == "h3":
            self.capture = "name"
            self.capture_text = []
        elif tag == "span" and self.info_depth == self.div_depth:
            self.capture = "info"
            self.capture_text = []
        elif tag == "a":
            href = attributes.get("href") or ""
            match = re.search(r"/reservation-(group|individual)/?$", urlsplit(href).path)
            if match:
                self.current["reservation_urls"][match.group(1)] = urljoin(SOURCE_URL, href)

    def handle_data(self, data: str) -> None:
        if self.current is None:
            return
        if self.capture in ("name", "info"):
            self.capture_text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if self.current is None:
            return
        if tag == "h3" and self.capture == "name":
            self.current["name_parts"].append(clean_text("".join(self.capture_text)))
            self.capture = None
            self.capture_text = []
        elif tag == "span" and self.capture == "info":
            value = clean_text("".join(self.capture_text))
            if value:
                self.current["info_spans"].append(value)
            self.capture = None
            self.capture_text = []
        elif tag == "div":
            if self.info_depth == self.div_depth:
                self.info_depth = None
            self.div_depth -= 1
            if self.div_depth == 0:
                self.finish_current()

    def finish_current(self) -> None:
        item = self.current or {}
        name = clean_text(" ".join(item.get("name_parts", [])))
        urls = item.get("reservation_urls", {})
        paths = [urlsplit(url).path.strip("/").split("/") for url in urls.values()]
        slug = next((parts[1] for parts in paths if len(parts) >= 2), "")
        if name and slug and urls:
            info = item.get("info_spans", [])
            description_url = SOURCE_URL + "?" + urlencode({"branch": self.branch_code})
            self.excursions.append({
                "id": slug,
                "name": name,
                "detailPageUrl": description_url,
                "targetAudience": {"value": [value.strip() for value in (info[1].split(",") if len(info) > 1 else []) if value.strip()]},
                "duration": {"value": info[0] if info else ""},
                "reservation_urls": urls,
            })
        self.current = None
        self.div_depth = 0
        self.info_depth = None
        self.capture = None
        self.capture_text = []


def fetch_page(url: str) -> CatalogPageParser:
    request = Request(url, headers={"User-Agent": USER_AGENT})
    with urlopen(request, timeout=REQUEST_TIMEOUT) as response:
        if response.status != 200:
            raise URLError(f"HTTP {response.status} while fetching {url}")
        page = response.read().decode("utf-8", "replace")
    parser = CatalogPageParser()
    parser.source_html = page
    parser.feed(page)
    parser.close()
    return parser


def clean_text(value: str | None) -> str:
    return " ".join((value or "").replace("\xa0", " ").split())


def fetch_catalog(delay_seconds: float = BRANCH_DELAY_SECONDS) -> dict:
    source_page = fetch_page(SOURCE_URL)
    if not source_page.cities:
        raise ValueError("The source page does not contain the city catalog.")

    cities = []
    seen_codes: set[str] = set()
    detail_pages_fetched = 0
    for source_city in source_page.cities:
        code = str(source_city.get("code", "")).strip()
        if not code or code in seen_codes:
            continue
        seen_codes.add(code)
        branch_url = f"{SOURCE_URL}?{urlencode({'branch': code})}"

        if cities and delay_seconds > 0:
            time.sleep(delay_seconds)
        branch_page = fetch_page(branch_url)
        if not branch_page.cities:
            raise ValueError(f"The branch page for {code} does not contain city data.")

        source_excursions = branch_page.excursions
        list_format = "excursions-list"
        if not source_excursions:
            legacy_page = LegacyExcursionsParser(code)
            legacy_page.feed(branch_page.source_html)
            source_excursions = legacy_page.excursions
            list_format = "branch-events"

        excursions = []
        for item in source_excursions:
            relative_url = item.get("detailPageUrl")
            excursion_id = str(item.get("id", "")).strip()
            name = clean_text(item.get("name"))
            if not relative_url or not excursion_id or not name:
                continue
            audience = item.get("targetAudience", {}).get("value", [])
            duration = item.get("duration", {}).get("value", "")
            reservation_urls = dict(item.get("reservation_urls", {}))
            if list_format == "excursions-list":
                if detail_pages_fetched and DETAIL_DELAY_SECONDS > 0:
                    time.sleep(DETAIL_DELAY_SECONDS)
                detail_page = fetch_page(urljoin(SOURCE_URL, relative_url))
                detail_pages_fetched += 1
                reservation_urls.update(detail_page.reservation_urls)
            excursions.append({
                "id": excursion_id,
                "name": name,
                "description_url": urljoin(SOURCE_URL, relative_url),
                "target_audience": [clean_text(value) for value in audience if clean_text(value)],
                "duration": clean_text(duration),
                "reservation_urls": reservation_urls,
            })

        count_match = re.search(r"^(\d+)\s+экскурс", clean_text(source_city.get("info")), re.IGNORECASE)
        if count_match and int(count_match.group(1)) != len(excursions):
            raise ValueError(
                f"The source page says {source_city['name']} has {count_match.group(1)} excursions, "
                f"but {len(excursions)} were parsed."
            )

        cities.append({
            "id": str(source_city.get("id", "")).strip(),
            "code": code,
            "name": clean_text(source_city.get("name")),
            "url": branch_url,
            "info": clean_text(source_city.get("info")),
            "suspended": bool(source_city.get("suspended")),
            "list_format": list_format,
            "excursion_count": len(excursions),
            "excursions": excursions,
        })

    if not cities:
        raise ValueError("The source page returned no usable cities.")

    return {
        "source_url": SOURCE_URL,
        "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "cities": cities,
    }


def write_catalog(path: Path, catalog: dict) -> None:
    validate_catalog(catalog)
    write_json_atomic(path, catalog)


def write_json_atomic(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                                         prefix=path.name + '.', suffix='.tmp', delete=False) as temporary:
            temporary_path = Path(temporary.name)
            temporary.write(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
            temporary.flush()
            os.fsync(temporary.fileno())
        temporary_path.replace(path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def same_file(first: Path, second: Path) -> bool:
    if first.resolve() == second.resolve():
        return True
    try:
        return first.samefile(second)
    except (FileNotFoundError, NotADirectoryError):
        return False


def validate_catalog(catalog: object) -> None:
    if not isinstance(catalog, dict) or not isinstance(catalog.get('cities'), list) or not catalog['cities']:
        raise ValueError('Каталог пуст или повреждён: ожидается непустой список cities.')
    if not isinstance(catalog.get('updated_at'), str) or not catalog['updated_at']:
        raise ValueError('Некорректное поле updated_at.')
    codes = set()
    count = 0
    for city in catalog['cities']:
        if not isinstance(city, dict) or not city.get('code') or not city.get('name') or not isinstance(city.get('excursions'), list):
            raise ValueError('Повреждена запись города в каталоге.')
        if city['code'] in codes:
            raise ValueError(f"Повтор кода города: {city['code']}")
        codes.add(city['code'])
        if type(city.get('excursion_count')) is not int or city['excursion_count'] != len(city['excursions']):
            raise ValueError(f"Некорректное поле excursion_count города {city['code']}.")
        ids = set()
        for item in city['excursions']:
            if not isinstance(item, dict) or not item.get('id') or not item.get('name') or not isinstance(item.get('reservation_urls'), dict):
                raise ValueError(f"Повреждена экскурсия города {city['code']}.")
            if str(item['id']) in ids:
                raise ValueError(f"Повтор ID экскурсии в городе {city['code']}: {item['id']}")
            ids.add(str(item['id']))
            for mode, url in item['reservation_urls'].items():
                parsed = urlsplit(url)
                if mode not in ('group', 'individual') or parsed.scheme != 'https' or parsed.netloc != 'museum.cbr.ru' or not re.search(rf'/reservation-{mode}/?$', parsed.path):
                    raise ValueError(f"Некорректная ссылка записи: {url}")
            count += 1
    if not count:
        raise ValueError('Каталог не содержит ни одной экскурсии.')


def catalog_diff(old: dict, new: dict) -> dict:
    validate_catalog(old)
    validate_catalog(new)
    def index(value):
        return {f"{city['code']}:{item['id']}": {**item, 'city_name': city['name'], 'suspended': city.get('suspended', False)}
                for city in value.get('cities', []) for item in city.get('excursions', [])}
    before, after = index(old), index(new)
    return {'added': {key: after[key] for key in sorted(after.keys() - before.keys())},
            'removed': {key: before[key] for key in sorted(before.keys() - after.keys())},
            'changed': {key: {'before': before[key], 'after': after[key]} for key in sorted(before.keys() & after.keys())
                        if before[key] != after[key]}}


def main() -> None:
    argument_parser = argparse.ArgumentParser(description="Refresh the Museum of the Bank of Russia catalog.")
    argument_parser.add_argument("--output", type=Path, default=Path(__file__).with_name("catalog.candidate.json"))
    argument_parser.add_argument("--compare", type=Path, default=Path(__file__).with_name("catalog.json"))
    argument_parser.add_argument("--input", type=Path, help='Проверить сохранённый кандидат без сетевых запросов.')
    argument_parser.add_argument("--report", type=Path, default=Path('catalog.diff.json'))
    arguments = argument_parser.parse_args()
    protected = [arguments.compare, arguments.output, Path(__file__).with_name('catalog.json')]
    if arguments.input:
        protected.append(arguments.input)
    if arguments.report.is_dir() or any(same_file(arguments.report, path) for path in protected):
        raise ValueError('Отчёт --report должен записываться в отдельный файл, не совпадающий с каталогом.')
    if arguments.output.is_dir() or any(same_file(arguments.output, path) for path in
                                       (arguments.compare, Path(__file__).with_name('catalog.json'))):
        raise ValueError('Сначала сохраните и проверьте отдельный кандидат; заменяйте catalog.json вручную.')
    catalog = json.loads(arguments.input.read_text(encoding='utf-8')) if arguments.input else fetch_catalog()
    previous = json.loads(arguments.compare.read_text(encoding='utf-8'))
    report = catalog_diff(previous, catalog)
    excursion_count = sum(city['excursion_count'] for city in catalog['cities'])
    summary = (f"Saved {len(catalog['cities'])} cities and {excursion_count} excursions "
               f"to {arguments.output} ({catalog['updated_at']}).")
    report_bytes = (json.dumps(report, ensure_ascii=False, indent=2) + '\n').encode('utf-8')
    catalog_bytes = (json.dumps(catalog, ensure_ascii=False, indent=2) + '\n').encode('utf-8')
    artifacts = [(arguments.report, report_bytes)]
    if arguments.input is None or not same_file(arguments.input, arguments.output):
        artifacts.append((arguments.output, catalog_bytes))
    _publish_artifacts(artifacts)
    print(summary)


def _publish_artifacts(artifacts: list[tuple[Path, bytes]]) -> None:
    with _publication_lock(artifacts):
        _publish_artifacts_locked(artifacts)


def _publish_artifacts_locked(artifacts: list[tuple[Path, bytes]]) -> None:
    staged: dict[Path, Path] = {}
    backups: dict[Path, Path | None] = {}
    try:
        for destination, content in artifacts:
            destination.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(mode='wb', dir=destination.parent,
                                             prefix=destination.name + '.', suffix='.tmp', delete=False) as file:
                staged[destination] = Path(file.name)
                file.write(content)
                file.flush()
                os.fsync(file.fileno())
            if destination.exists():
                with tempfile.NamedTemporaryFile(dir=destination.parent, prefix=destination.name + '.',
                                                 suffix='.bak', delete=False) as file:
                    backup = Path(file.name)
                backups[destination] = backup
                shutil.copy2(destination, backup)
            else:
                backups[destination] = None
        published = []
        try:
            for destination, _ in artifacts:
                staged[destination].replace(destination)
                published.append(destination)
        except OSError:
            for destination in reversed(published):
                backup = backups[destination]
                if backup is None:
                    destination.unlink(missing_ok=True)
                else:
                    os.replace(backup, destination)
                    backups[destination] = None
            raise
    finally:
        for path in (*staged.values(), *(backup for backup in backups.values() if backup is not None)):
            path.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
