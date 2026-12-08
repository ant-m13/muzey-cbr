"""Fetch the public city and excursion catalog from museum.cbr.ru."""

from __future__ import annotations

import argparse
import json
import re
import time
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode, urljoin, urlsplit
from urllib.request import Request, urlopen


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
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = path.with_suffix(path.suffix + ".tmp")
    temporary_path.write_text(json.dumps(catalog, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary_path.replace(path)


def main() -> None:
    argument_parser = argparse.ArgumentParser(description="Refresh the Museum of the Bank of Russia catalog.")
    argument_parser.add_argument("--output", type=Path, default=Path(__file__).with_name("catalog.json"))
    arguments = argument_parser.parse_args()
    catalog = fetch_catalog()
    write_catalog(arguments.output, catalog)
    excursion_count = sum(city["excursion_count"] for city in catalog["cities"])
    print(
        f"Saved {len(catalog['cities'])} cities and {excursion_count} excursions "
        f"to {arguments.output} ({catalog['updated_at']})."
    )


if __name__ == "__main__":
    main()
