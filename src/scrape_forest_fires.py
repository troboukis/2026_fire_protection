#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
scrape_forest_fires.py
----------------------
Collects forest/agricultural fire events from the Hellenic Fire Service JSON feed:

    https://symvanta.fireservice.gr/index.php?feed=1

Output: upserts the cumulative latest-state dataset into `public.current_fires`.

Requirements:
    pip install requests psycopg2-binary

Usage:
    python scrape_forest_fires.py
    # optional:
    python scrape_forest_fires.py --dry-run  # preview using read-only database access
    python scrape_forest_fires.py --db-path DATABASE_URL

Apply sql/071_current_fires_json_feed.sql before the first database update.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import importlib.util
import json
import math
import os
import re
import sys
import unicodedata
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from typing import Iterable
from zoneinfo import ZoneInfo

import psycopg2
import requests
from psycopg2.extras import RealDictCursor, execute_values

URL = "https://symvanta.fireservice.gr/index.php?feed=1"
LIVE_PAGE_SOURCE = "fireservice_live_page"
FEED_COORDINATES = "fireservice_feed"
ATHENS_TZ = ZoneInfo("Europe/Athens")
FEED_MAX_AGE = timedelta(minutes=30)
FEED_STATUS = {"3": "ΣΕ ΕΞΕΛΙΞΗ", "4": "ΜΕΡΙΚΟΣ ΕΛΕΓΧΟΣ", "5": "ΠΛΗΡΗΣ ΕΛΕΓΧΟΣ", "6": "ΛΗΞΗ"}
ROOT = Path(__file__).resolve().parents[1]
FIRE_MUNICIPALITY_MAPPING_PATH = ROOT / "data" / "mappings" / "fire_municipality_mapping.csv"
REGION_TO_MUNICIPALITIES_PATH = ROOT / "data" / "mappings" / "region_to_municipalities.csv"
MUNICIPALITY_NORMALIZATION_PATH = ROOT / "municipality_normalization.py"
CURRENT_FIRES_TABLE = "public.current_fires"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "image/avif,image/webp,*/*;q=0.8"
    ),
    "Accept-Language": "el-GR,el;q=0.9,en-US;q=0.8,en;q=0.7",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
}

# Greek keywords that identify a forest/wildland fire in the category column.
FOREST_KEYWORDS = (
    "ΔΑΣΙΚ",       # ΔΑΣΙΚΗ / ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ / ΔΑΣΙΚΗ ΠΥΡΚΑΓΙΑ
    "ΑΓΡΟΤΟΔΑΣΙΚ", # ΑΓΡΟΤΟΔΑΣΙΚΗ ΠΥΡΚΑΓΙΑ (agro-forest)
    "ΥΠΑΙΘΡΟΥ",    # ΠΥΡΚΑΓΙΑ ΥΠΑΙΘΡΟΥ
    "ΧΟΡΤΟΛΙΒ",    # ΧΟΡΤΟΛΙΒΑΔΙΚΗ ΠΥΡΚΑΓΙΑ
)


def strip_accents(s: str) -> str:
    """Remove Greek diacritics so matching is tone-insensitive."""
    if not s:
        return ""
    nfkd = unicodedata.normalize("NFD", s)
    return "".join(c for c in nfkd if not unicodedata.combining(c)).upper()


def is_forest_fire(category: str) -> bool:
    """Return True if the category looks like a forest/wildland fire."""
    c = strip_accents(category or "")
    return any(k in c for k in FOREST_KEYWORDS)


def clean(text: object | None) -> str:
    if text is None:
        return ""
    if isinstance(text, str):
        raw = text
    else:
        raw = str(text)
    if not raw:
        return ""
    return re.sub(r"\s+", " ", raw).strip()


def _load_normalize_municipality():
    spec = importlib.util.spec_from_file_location(
        "fire_protection_municipality_normalization",
        MUNICIPALITY_NORMALIZATION_PATH,
    )
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load {MUNICIPALITY_NORMALIZATION_PATH}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.normalizeMunicipality


normalize_municipality_base = _load_normalize_municipality()


def normalize_region_value(value: str | None) -> str:
    return re.sub(r"^ΠΕΡΙΦΕΡΕΙΑ\s+", "", strip_accents(value or "")).strip()


def normalize_municipality_value(value: str | None) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    normalized = normalize_municipality_base(text)
    normalized = strip_accents(normalized)
    normalized = normalized.replace("(", "").replace(")", "")
    normalized = re.sub(r"\s*-\s*", " - ", normalized)
    return clean(normalized)


def _csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def resolve_database_url(db_path: str | None) -> str:
    if db_path:
        normalized = normalize_database_url(db_path)
        if normalized:
            return normalized

    env_value = normalize_database_url(os.getenv("DATABASE_URL"))
    if env_value:
        return env_value

    env_path = ROOT / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            if key.strip() == "DATABASE_URL" and value.strip():
                normalized = normalize_database_url(value)
                if normalized:
                    return normalized

    raise ValueError("Δεν βρέθηκε DATABASE_URL ούτε δόθηκε db_path.")


def normalize_database_url(raw: str | None) -> str:
    value = str(raw or "").strip().strip("'\"")
    if not value:
        return ""
    if value.startswith("DATABASE_URL="):
        value = value.split("=", 1)[1].strip().strip("'\"")
    return value


def read_env_value(name: str) -> str | None:
    value = os.getenv(name)
    if value and value.strip():
        return value.strip().strip("'\"")

    env_path = ROOT / ".env"
    if not env_path.exists():
        return None

    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, raw_value = line.split("=", 1)
        if key.strip() == name and raw_value.strip():
            return raw_value.strip().strip("'\"")
    return None


@lru_cache(maxsize=1)
def municipality_lookup() -> tuple[dict[str, dict[str, str]], dict[str, list[dict[str, str]]]]:
    canonical_by_key: dict[str, dict[str, str]] = {}
    alias_lookup: dict[str, list[dict[str, str]]] = {}

    for row in _csv_rows(REGION_TO_MUNICIPALITIES_PATH):
        municipality_key = clean(row.get("municipality_id"))
        municipality_name = clean(row.get("municipality_name"))
        region = clean(row.get("region_id"))
        if not municipality_key or not municipality_name or not region:
            continue
        canonical = {
            "municipality_key": municipality_key,
            "municipality_normalized_value": normalize_municipality_value(municipality_name),
            "region": region,
        }
        canonical_by_key[municipality_key] = canonical
        for alias_value in (municipality_name, row.get("pdf_municipality_name")):
            alias = normalize_municipality_value(alias_value)
            if alias:
                alias_lookup.setdefault(alias, []).append(canonical)

    for row in _csv_rows(FIRE_MUNICIPALITY_MAPPING_PATH):
        raw_key = clean(row.get("municipality_id"))
        if not raw_key:
            continue
        municipality_key = raw_key[:-2] if raw_key.endswith(".0") else raw_key
        canonical = canonical_by_key.get(municipality_key)
        if not canonical:
            municipality_name = clean(row.get("municipality_name"))
            region = clean(row.get("region_id"))
            if not municipality_name or not region:
                continue
            canonical = {
                "municipality_key": municipality_key,
                "municipality_normalized_value": normalize_municipality_value(municipality_name),
                "region": region,
            }
            canonical_by_key[municipality_key] = canonical
        for alias_value in (row.get("fire_name"), row.get("normalized")):
            alias = normalize_municipality_value(alias_value)
            if alias:
                alias_lookup.setdefault(alias, []).append(canonical)

    return canonical_by_key, alias_lookup


def _matching_alias_rows(alias: str, region: str) -> list[dict[str, str]]:
    _, alias_lookup = municipality_lookup()
    candidates = alias_lookup.get(alias, [])
    if not candidates:
        return []
    if region:
        region_matches = [row for row in candidates if normalize_region_value(row["region"]) == region]
        if region_matches:
            candidates = region_matches

    deduped: dict[str, dict[str, str]] = {}
    for row in candidates:
        deduped[row["municipality_key"]] = row
    return list(deduped.values())


def _select_municipality_match(alias: str, matches: list[dict[str, str]]) -> dict[str, str] | None:
    if len(matches) == 1:
        return matches[0]

    exact_canonical_matches = [
        row
        for row in matches
        if normalize_municipality_value(row.get("municipality_normalized_value")) == alias
    ]
    if len(exact_canonical_matches) == 1:
        return exact_canonical_matches[0]

    return None


def resolve_municipality(municipality_raw: str | None, region: str | None) -> dict[str, str]:
    region_norm = normalize_region_value(region)
    municipality_norm = normalize_municipality_value(municipality_raw)
    if not municipality_norm:
        return {
            "municipality_key": "",
            "municipality_normalized_value": "",
            "municipality_raw": clean(municipality_raw),
        }

    parts = [part for part in municipality_norm.split(" - ") if part]
    for size in range(len(parts), 0, -1):
        alias = " - ".join(parts[:size])
        matches = _matching_alias_rows(alias, region_norm)
        match = _select_municipality_match(alias, matches)
        if match:
            return {
                "municipality_key": match["municipality_key"],
                "municipality_normalized_value": match["municipality_normalized_value"],
                "municipality_raw": clean(municipality_raw),
            }

    matches = _matching_alias_rows(municipality_norm, region_norm)
    match = _select_municipality_match(municipality_norm, matches)
    if match:
        return {
            "municipality_key": match["municipality_key"],
            "municipality_normalized_value": match["municipality_normalized_value"],
            "municipality_raw": clean(municipality_raw),
        }

    return {
        "municipality_key": "",
        "municipality_normalized_value": municipality_norm,
        "municipality_raw": clean(municipality_raw),
    }


def load_db_municipality_normalized_lookup(conn) -> dict[str, str]:
    cur = conn.cursor()
    cur.execute(
        """
        SELECT municipality_key, municipality_normalized_value
        FROM public.municipality_normalized_name
        WHERE municipality_key IS NOT NULL
          AND municipality_normalized_value IS NOT NULL
        """
    )
    rows = cur.fetchall()
    cur.close()
    return {
        clean(municipality_key): clean(municipality_normalized_value)
        for municipality_key, municipality_normalized_value in rows
        if municipality_key is not None and municipality_normalized_value is not None
    }


def enrich_events_with_municipalities(
    events: Iterable[dict],
    db_normalized_lookup: dict[str, str] | None = None,
) -> list[dict]:
    enriched: list[dict] = []
    for event in events:
        municipality_info = resolve_municipality(event.get("municipality", ""), event.get("region", ""))
        row = dict(event)
        row["municipality_key"] = municipality_info["municipality_key"]
        row["municipality_raw"] = municipality_info["municipality_raw"]
        row["municipality_normalized_value"] = (
            (db_normalized_lookup or {}).get(municipality_info["municipality_key"])
            or municipality_info["municipality_normalized_value"]
        )
        enriched.append(row)
    return enriched


def refresh_existing_municipality_fields(
    rows: Iterable[dict],
    db_normalized_lookup: dict[str, str] | None = None,
) -> list[dict]:
    refreshed: list[dict] = []
    for existing in rows:
        row = dict(existing)
        municipality_source = clean(row.get("municipality_raw")) or clean(row.get("municipality_normalized_value"))
        municipality_info = resolve_municipality(municipality_source, row.get("region", ""))
        if municipality_info["municipality_key"]:
            row["municipality_key"] = municipality_info["municipality_key"]
            row["municipality_raw"] = clean(row.get("municipality_raw")) or municipality_info["municipality_raw"]
            row["municipality_normalized_value"] = (
                (db_normalized_lookup or {}).get(municipality_info["municipality_key"])
                or municipality_info["municipality_normalized_value"]
            )
        refreshed.append(row)
    return refreshed


def compute_days_burning(start: str | None, scraped_on: date | None = None) -> str:
    text = clean(start)
    if not text:
        return ""
    try:
        start_date = datetime.strptime(text, "%d/%m/%Y").date()
    except ValueError:
        return ""
    current_date = scraped_on or date.today()
    if start_date > current_date:
        return ""
    return str((current_date - start_date).days + 1)


def compute_status_updated_at(raw: str | None, scraped_at: datetime) -> str:
    text = clean(raw)
    if not text:
        return ""

    match = re.search(
        r"Τελευταία\s+Ενημέρωση\s+πριν\s+από\s+(\d+)\s+"
        r"(δευτερόλεπτα|δευτερόλεπτο|λεπτά|λεπτό|ώρες|ώρα|ημέρες|ημέρα)",
        text,
        flags=re.IGNORECASE,
    )
    if not match:
        return ""

    amount = int(match.group(1))
    unit = strip_accents(match.group(2))

    if unit.startswith("ΔΕΥΤΕΡΟ"):
        delta = timedelta(seconds=amount)
    elif unit.startswith("ΛΕΠ"):
        delta = timedelta(minutes=amount)
    elif unit.startswith("ΩΡ"):
        delta = timedelta(hours=amount)
    elif unit.startswith("ΗΜΕΡ"):
        delta = timedelta(days=amount)
    else:
        return ""

    return (scraped_at - delta).isoformat(timespec="seconds")


def parse_decimal_or_none(value: object | None) -> float | None:
    text = clean(value)
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def build_geocode_query(row: dict) -> str:
    municipality_raw = clean(row.get("municipality_raw") or row.get("municipality"))
    region = clean(row.get("region"))
    parts = [part for part in re.split(r"\s+-\s+", municipality_raw) if part]
    location_parts = list(reversed(parts)) if len(parts) > 1 else parts
    query_parts = location_parts + ([region] if region else []) + ["Ελλάδα"]
    deduped_parts: list[str] = []
    for part in query_parts:
        normalized = normalize_identity_value(part)
        if not normalized or any(normalize_identity_value(existing) == normalized for existing in deduped_parts):
            continue
        deduped_parts.append(part)
    return ", ".join(deduped_parts)


def resolve_google_geocoding_api_key(raw_api_key: str | None = None) -> str:
    value = clean(raw_api_key).strip("'\"")
    if value:
        return value
    env_value = read_env_value("GOOGLE_GEOCODING_API_KEY")
    if env_value:
        return env_value
    raise ValueError("Missing GOOGLE_GEOCODING_API_KEY")


def geolocate_point(query: str, api_key: str, timeout: int = 30) -> dict[str, object] | None:
    if not clean(query):
        return None

    response = requests.get(
        "https://maps.googleapis.com/maps/api/geocode/json",
        params={
            "address": query,
            "key": api_key,
            "region": "gr",
        },
        timeout=timeout,
    )
    response.raise_for_status()
    data = response.json()
    if data.get("status") != "OK":
        return None

    results = data.get("results") or []
    if not results:
        return None
    result = results[0]
    location = ((result.get("geometry") or {}).get("location") or {})
    lat = parse_decimal_or_none(location.get("lat"))
    lon = parse_decimal_or_none(location.get("lng"))
    if lat is None or lon is None:
        return None

    return {
        "lat": lat,
        "lon": lon,
        "formatted_address": clean(result.get("formatted_address")),
        "place_id": clean(result.get("place_id")),
    }


def existing_geocoding_for_event(event: dict, existing_rows: list[dict] | None) -> dict[str, str] | None:
    if not existing_rows:
        return None

    normalized_existing_rows = [normalize_existing_incident_row(row) for row in existing_rows]
    existing_by_key = {
        row["incident_key"]: dict(row)
        for row in normalized_existing_rows
        if clean(row.get("incident_key"))
    }
    existing_by_base: dict[str, list[dict[str, str]]] = {}
    for row in normalized_existing_rows:
        existing_by_base.setdefault(build_incident_base(row), []).append(row)

    base = build_incident_base(event)
    start = clean(event.get("start"))
    incident_key = (
        build_incident_key(base, start)
        if start
        else choose_existing_incident_key(base, existing_by_base.get(base, []))
    )
    existing = existing_by_key.get(incident_key)
    feed_id = clean(event.get("fireservice_incident_id"))
    if feed_id:
        existing = next((row for row in normalized_existing_rows if row.get("fireservice_incident_id") == feed_id), existing)
    if not existing or not clean(existing.get("lat")) or not clean(existing.get("lon")):
        return None

    return {
        "lat": existing["lat"],
        "lon": existing["lon"],
        "formatted_address": clean(existing.get("formatted_address")),
        "place_id": clean(existing.get("place_id")),
        "geocode_query": clean(existing.get("geocode_query")),
        "geocoded_at": clean(existing.get("geocoded_at")),
        "coordinate_source": clean(existing.get("coordinate_source")),
    }


def geolocate_events(
    events: Iterable[dict],
    api_key: str | None,
    scraped_at: datetime,
    existing_rows: list[dict] | None = None,
) -> list[dict]:
    geocode_cache: dict[str, dict[str, object] | None] = {}
    enriched: list[dict] = []
    resolved_api_key: str | None = None

    for event in events:
        row = dict(event)
        if row.get("coordinate_source") == FEED_COORDINATES and valid_coordinates(row.get("lat"), row.get("lon")):
            enriched.append(row)
            continue
        query = build_geocode_query(row)
        row["geocode_query"] = query
        is_active = normalize_identity_value(row.get("status")) != "ΛΗΞΗ"
        existing_geocoding = existing_geocoding_for_event(row, existing_rows) if is_active else None
        if existing_geocoding:
            row.update(existing_geocoding)
            row["coordinate_source"] = existing_geocoding.get("coordinate_source")
            enriched.append(row)
            continue
        if is_active and query and query not in geocode_cache:
            if resolved_api_key is None:
                resolved_api_key = resolve_google_geocoding_api_key(api_key)
            geocode_cache[query] = geolocate_point(query, resolved_api_key)
        geo = geocode_cache.get(query) if is_active else None
        if geo:
            row["lat"] = geo["lat"]
            row["lon"] = geo["lon"]
            row["formatted_address"] = geo["formatted_address"]
            row["place_id"] = geo["place_id"]
            row["geocoded_at"] = scraped_at.isoformat(timespec="seconds")
            row["coordinate_source"] = "google"
        else:
            row["lat"] = None
            row["lon"] = None
            row["formatted_address"] = ""
            row["place_id"] = ""
            row["geocoded_at"] = ""
        enriched.append(row)

    return enriched


def normalize_identity_value(value: str | None) -> str:
    return clean(strip_accents(value or ""))


def build_incident_base(row: dict) -> str:
    return "||".join(
        [
            normalize_identity_value(row.get("category")),
            normalize_region_value(row.get("region")),
            clean(row.get("municipality_key")),
            normalize_municipality_value(row.get("municipality_normalized_value") or row.get("municipality_raw")),
            normalize_municipality_value(row.get("municipality_raw")),
            normalize_identity_value(row.get("fuel_type")),
        ]
    )


def build_incident_key(base: str, start: str | None) -> str:
    payload = f"{base}||{clean(start) or 'NO_START'}"
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()[:20]


def parse_iso_datetime(value: str | None) -> datetime:
    text = clean(value)
    if not text:
        return datetime.min.replace(tzinfo=timezone.utc)
    try:
        parsed = datetime.fromisoformat(text)
        return parsed.replace(tzinfo=parsed.tzinfo or timezone.utc).astimezone(timezone.utc)
    except ValueError:
        return datetime.min.replace(tzinfo=timezone.utc)


def current_duplicate_rank(row: dict[str, str]) -> tuple[datetime, bool, bool, datetime]:
    return (
        parse_iso_datetime(row.get("status_updated_at")),
        normalize_identity_value(row.get("status")) != "ΛΗΞΗ",
        bool(clean(row.get("start"))),
        parse_iso_datetime(row.get("last_seen_at")),
    )


def choose_current_duplicate(existing: dict[str, str], candidate: dict[str, str]) -> dict[str, str]:
    if current_duplicate_rank(candidate) > current_duplicate_rank(existing):
        return candidate
    return existing


def materialize_event_row(event: dict, scraped_at: datetime) -> dict[str, str]:
    row = dict(event)
    row["last_seen_at"] = scraped_at.isoformat(timespec="seconds")
    row["days_burning"] = compute_days_burning(row.get("start"), scraped_at.date())
    row["status_updated_at"] = compute_status_updated_at(row.get("raw"), scraped_at)
    return row


def normalize_existing_incident_row(row: dict) -> dict[str, str]:
    normalized_row: dict[str, str] = {}
    for key, value in row.items():
        if isinstance(value, datetime):
            normalized_row[str(key)] = value.replace(microsecond=0).isoformat()
        elif isinstance(value, date):
            normalized_row[str(key)] = value.strftime("%d/%m/%Y")
        elif isinstance(value, bool):
            normalized_row[str(key)] = "true" if value else "false"
        else:
            normalized_row[str(key)] = clean(value)

    base = build_incident_base(normalized_row)
    normalized_row["incident_key"] = clean(normalized_row.get("incident_key")) or build_incident_key(
        base,
        normalized_row.get("start"),
    )
    observed_at = clean(normalized_row.get("last_seen_at")) or clean(normalized_row.get("first_seen_at"))
    normalized_row["first_seen_at"] = clean(normalized_row.get("first_seen_at")) or observed_at
    normalized_row["last_seen_at"] = clean(normalized_row.get("last_seen_at")) or observed_at
    normalized_row["is_current"] = clean(normalized_row.get("is_current")).lower() or "false"
    return normalized_row


def choose_existing_incident_key(base: str, candidates: list[dict[str, str]]) -> str:
    if not candidates:
        return build_incident_key(base, "")
    ranked = sorted(
        candidates,
        key=lambda row: (
            parse_iso_datetime(row.get("last_seen_at")),
            parse_iso_datetime(row.get("status_updated_at")),
            parse_iso_datetime(row.get("first_seen_at")),
        ),
        reverse=True,
    )
    return clean(ranked[0].get("incident_key")) or build_incident_key(base, ranked[0].get("start"))


def merge_with_existing(
    current_events: list[dict],
    existing_rows: list[dict],
    scraped_at: datetime,
) -> list[dict[str, str]]:
    scrape_time = scraped_at
    normalized_existing_rows = [normalize_existing_incident_row(row) for row in existing_rows]
    existing_by_key = {
        row["incident_key"]: dict(row)
        for row in normalized_existing_rows
        if clean(row.get("incident_key"))
    }
    existing_by_base: dict[str, list[dict[str, str]]] = {}
    for row in normalized_existing_rows:
        existing_by_base.setdefault(build_incident_base(row), []).append(row)

    merged_by_key = {key: dict(row) for key, row in existing_by_key.items()}
    current_keys: set[str] = set()

    for event in current_events:
        row = materialize_event_row(event, scrape_time)
        base = build_incident_base(row)
        start = clean(row.get("start"))
        incident_key = (
            build_incident_key(base, start)
            if start
            else choose_existing_incident_key(base, existing_by_base.get(base, []))
        )
        duplicate_current_key = incident_key in current_keys
        current_keys.add(incident_key)

        existing = merged_by_key.get(incident_key, {})
        merged = dict(existing)
        merged.update(row)
        if not clean(row.get("start")) and clean(existing.get("start")):
            merged["start"] = clean(existing.get("start"))
            merged["days_burning"] = compute_days_burning(merged["start"], scrape_time.date())
        for geocode_field in (
            "lat",
            "lon",
            "formatted_address",
            "place_id",
            "geocode_query",
            "geocoded_at",
        ):
            if not clean(merged.get(geocode_field)) and clean(existing.get(geocode_field)):
                merged[geocode_field] = clean(existing.get(geocode_field))
        observed_at = clean(row.get("last_seen_at")) or scrape_time.isoformat(timespec="seconds")
        merged["incident_key"] = incident_key
        merged["first_seen_at"] = clean(existing.get("first_seen_at")) or clean(existing.get("last_seen_at")) or observed_at
        merged["last_seen_at"] = observed_at
        merged["is_current"] = "true"
        if duplicate_current_key:
            merged_by_key[incident_key] = choose_current_duplicate(merged_by_key[incident_key], merged)
        else:
            merged_by_key[incident_key] = merged

    for incident_key, row in list(merged_by_key.items()):
        if incident_key not in current_keys:
            row["is_current"] = "false"
            row["status"] = "ΛΗΞΗ"
            observed_at = clean(row.get("last_seen_at")) or clean(row.get("first_seen_at"))
            row["first_seen_at"] = clean(row.get("first_seen_at")) or observed_at
            row["last_seen_at"] = clean(row.get("last_seen_at")) or observed_at
            merged_by_key[incident_key] = row

    return sorted(
        merged_by_key.values(),
        key=lambda row: (
            clean(row.get("is_current")).lower() == "true",
            parse_iso_datetime(row.get("last_seen_at")),
            parse_iso_datetime(row.get("status_updated_at")),
            datetime.strptime(row["start"], "%d/%m/%Y") if clean(row.get("start")) else datetime.min,
            clean(row.get("incident_key")),
        ),
        reverse=True,
    )


def source_datetime(value: object) -> datetime:
    """The feed has local Greek wall-clock times without a UTC offset."""
    text = clean(value)
    if not text or " " not in text and "T" not in text:
        raise ValueError("Missing or invalid Fire Service timestamp")
    parsed = datetime.fromisoformat(text)
    return parsed.replace(tzinfo=parsed.tzinfo or ATHENS_TZ).astimezone(timezone.utc)


def valid_coordinates(lat: object, lon: object) -> bool:
    latitude, longitude = parse_decimal_or_none(lat), parse_decimal_or_none(lon)
    return (
        latitude is not None and longitude is not None
        and math.isfinite(latitude) and math.isfinite(longitude)
        and -90 <= latitude <= 90 and -180 <= longitude <= 180
        and (latitude, longitude) != (0, 0)
    )


class FeedUnavailable(RuntimeError):
    pass


def fetch_feed(url: str = URL, etag: str | None = None, timeout: int = 30) -> tuple[dict | None, str | None]:
    headers = {**HEADERS, "Accept": "application/json"}
    if etag:
        headers["If-None-Match"] = etag
    try:
        response = requests.get(url, headers=headers, timeout=timeout)
        response.raise_for_status()
    except requests.RequestException as exc:
        raise FeedUnavailable("Fire Service feed request failed") from exc
    if response.status_code == 304:
        if not etag:
            raise ValueError("Unexpected HTTP 304 without a previously stored feed")
        return None, etag
    payload = response.json()
    if not isinstance(payload, dict):
        raise ValueError("Fire Service feed must be a JSON object")
    return payload, response.headers.get("ETag")


def parse_feed(payload: dict, observed_at: datetime, *, url: str = URL, etag: str | None = None) -> list[dict]:
    """Validate the entire forest bucket before any database write or closure."""
    generated_at = source_datetime(payload.get("generated_at"))
    if not -timedelta(minutes=5) <= observed_at - generated_at <= FEED_MAX_AGE:
        raise ValueError("Fire Service feed is stale or has an invalid generation time")
    buckets = payload.get("buckets")
    if not isinstance(buckets, dict) or not isinstance(buckets.get("forest"), list):
        raise ValueError("Fire Service feed is missing the forest list")
    events: list[dict] = []
    seen: set[str] = set()
    for item in buckets["forest"]:
        if not isinstance(item, dict):
            raise ValueError("Invalid forest incident object")
        feed_id = clean(item.get("symban_id"))
        status_id = clean(item.get("statusid"))
        if not feed_id.isascii() or not feed_id.isdigit() or feed_id in seen:
            raise ValueError("Missing, invalid or duplicate Fire Service incident ID")
        if status_id not in FEED_STATUS:
            raise ValueError(f"Unknown forest incident status: {status_id}")
        seen.add(feed_id)
        start = datetime.strptime(clean(item.get("hmsym")), "%d/%m/%Y").date()
        if start > observed_at.astimezone(ATHENS_TZ).date():
            raise ValueError("Forest incident has a future start date")
        updated_at = source_datetime(item.get("last_update_datetime"))
        native_coordinates = valid_coordinates(item.get("latitude"), item.get("longitude"))
        events.append({
            "incident_key": f"fireservice-{feed_id}",
            "fireservice_incident_id": feed_id,
            "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
            "region": re.sub(r"^ΠΕΡΙΦΕΡΕΙΑ\s+", "", clean(item.get("perio")), flags=re.IGNORECASE),
            "regional_unit": "",  # per_xwr is a municipal unit, not a regional unit.
            "municipality": clean(item.get("dhmos")),
            "fuel_type": clean(item.get("incidentsubtype")),
            "start": start.strftime("%d/%m/%Y"),
            "days_burning": str((observed_at.astimezone(ATHENS_TZ).date() - start).days + 1),
            "status": FEED_STATUS[status_id],
            "status_updated_at": updated_at.isoformat(timespec="seconds"),
            "is_current": "false" if status_id == "6" else "true",
            "lat": float(item["latitude"]) if native_coordinates else None,
            "lon": float(item["longitude"]) if native_coordinates else None,
            "coordinate_source": FEED_COORDINATES if native_coordinates else "",
            "formatted_address": "", "place_id": "", "geocode_query": "", "geocoded_at": "",
            "source": LIVE_PAGE_SOURCE, "source_url": url,
            "source_account": "", "source_post_id": "",
            "source_location": clean(item.get("locationdescription")),
            "raw": json.dumps({"feed_url": url, "generated_at": payload["generated_at"], "etag": etag, "incident": item}, ensure_ascii=False),
        })
    return events


def stored_feed_etag(rows: list[dict], url: str, now: datetime) -> str | None:
    if any(row.get("source") == "fireservice_x" and clean(row.get("is_current")).lower() == "true" for row in rows):
        return None
    cached: list[tuple[datetime, str]] = []
    for row in rows:
        try:
            raw = json.loads(row.get("raw") or "null")
            if not isinstance(raw, dict) or raw.get("feed_url") != url or not raw.get("etag"):
                continue
            generated_at = source_datetime(raw.get("generated_at"))
            if -timedelta(minutes=5) <= now - generated_at <= FEED_MAX_AGE:
                cached.append((generated_at, str(raw["etag"])))
        except (ValueError, TypeError):
            continue
    return max(cached)[1] if cached else None


def reject_older_snapshot(payload: dict, rows: list[dict], url: str) -> None:
    generated_at = source_datetime(payload.get("generated_at"))
    for row in rows:
        try:
            raw = json.loads(row.get("raw") or "null")
            previous = source_datetime(raw.get("generated_at")) if isinstance(raw, dict) and raw.get("feed_url") == url else None
        except (ValueError, TypeError):
            continue
        if previous is not None and generated_at < previous:
            raise ValueError("Fire Service snapshot is older than the last stored snapshot")


def legacy_feed_match(event: dict, existing: dict) -> bool:
    """Only a unique match in both directions may inherit a legacy primary key."""
    return (
        not clean(existing.get("fireservice_incident_id"))
        and existing.get("source") in (LIVE_PAGE_SOURCE, "fireservice_x")
        and clean(existing.get("start")) == event["start"]
        and bool(event.get("municipality_key"))
        and event.get("municipality_key") == existing.get("municipality_key")
        and normalize_region_value(event.get("region")) == normalize_region_value(existing.get("region"))
        and bool(event.get("fuel_type"))
        and normalize_identity_value(event.get("fuel_type")) == normalize_identity_value(existing.get("fuel_type"))
    )


def merge_feed_incidents(events: list[dict], existing_rows: list[dict], observed_at: datetime) -> list[dict]:
    previous = [normalize_existing_incident_row(row) for row in existing_rows]
    merged = {row["incident_key"]: dict(row) for row in previous}
    by_feed_id: dict[str, dict] = {}
    for row in previous:
        feed_id = clean(row.get("fireservice_incident_id"))
        if feed_id:
            if feed_id in by_feed_id:
                raise ValueError("Duplicate Fire Service ID in existing incidents")
            by_feed_id[feed_id] = row
    candidates = {
        event["fireservice_incident_id"]: [row for row in previous if legacy_feed_match(event, row)]
        for event in events if event["fireservice_incident_id"] not in by_feed_id
    }
    current_keys: set[str] = set()
    observed = observed_at.isoformat(timespec="seconds")
    for event in events:
        feed_id = event["fireservice_incident_id"]
        existing = by_feed_id.get(feed_id)
        possible = candidates.get(feed_id, [])
        if existing is None and len(possible) == 1:
            key = possible[0]["incident_key"]
            if sum(any(row["incident_key"] == key for row in matches) for matches in candidates.values()) == 1:
                existing = possible[0]
        key = existing["incident_key"] if existing else event["incident_key"]
        row = dict(existing or {})
        row.update(event)
        row["incident_key"] = key
        row["first_seen_at"] = clean((existing or {}).get("first_seen_at")) or observed
        row["last_seen_at"] = observed
        if not valid_coordinates(row.get("lat"), row.get("lon")) and existing:
            for field in ("lat", "lon", "coordinate_source", "formatted_address", "place_id", "geocode_query", "geocoded_at"):
                row[field] = existing.get(field, "")
        merged[key] = row
        current_keys.add(key)
    for key, row in merged.items():
        if (
            key not in current_keys and clean(row.get("is_current")).lower() == "true"
            and row.get("source") in (LIVE_PAGE_SOURCE, "fireservice_x")
            and is_forest_fire(row.get("category", ""))
        ):
            row["is_current"] = "false"
            row["status"] = "ΛΗΞΗ"
    return list(merged.values())



def load_existing_incidents_db(conn) -> list[dict[str, str]]:
    cur = conn.cursor(cursor_factory=RealDictCursor)
    cur.execute(
        f"""
        SELECT
          incident_key,
          first_seen_at,
          last_seen_at,
          is_current,
          category,
          region,
          regional_unit,
          municipality_key,
          municipality_normalized_value,
          municipality_raw,
          fuel_type,
          start_date AS start,
          days_burning,
          status_updated_at,
          lat,
          lon,
          formatted_address,
          place_id,
          geocode_query,
          geocoded_at,
          status,
          raw,
          source, source_account, source_location, source_post_id, source_url,
          to_jsonb(cf) ->> 'fireservice_incident_id' AS fireservice_incident_id,
          to_jsonb(cf) ->> 'coordinate_source' AS coordinate_source
        FROM {CURRENT_FIRES_TABLE} cf
        """
    )
    rows = list(cur.fetchall())
    cur.close()
    return [dict(row) for row in rows]


def parse_iso_datetime_or_none(value: str | None) -> datetime | None:
    text = clean(value)
    if not text:
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def parse_start_date_or_none(value: str | None) -> date | None:
    text = clean(value)
    if not text:
        return None
    try:
        return datetime.strptime(text, "%d/%m/%Y").date()
    except ValueError:
        return None


def parse_int_or_none(value: str | None) -> int | None:
    text = clean(value)
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        return None


def parse_float_or_none(value: object | None) -> float | None:
    return parse_decimal_or_none(value)


def upsert_current_fires(conn, rows: list[dict[str, str]], *, commit: bool = True) -> None:
    if not rows:
        return
    payload = [
        (
            clean(row.get("incident_key")),
            parse_iso_datetime_or_none(row.get("first_seen_at")),
            parse_iso_datetime_or_none(row.get("last_seen_at")),
            clean(row.get("is_current")).lower() == "true",
            clean(row.get("category")),
            clean(row.get("region")) or None,
            clean(row.get("regional_unit")) or None,
            clean(row.get("municipality_key")) or None,
            clean(row.get("municipality_normalized_value")) or None,
            clean(row.get("municipality_raw")) or None,
            clean(row.get("fuel_type")) or None,
            parse_start_date_or_none(row.get("start")),
            parse_int_or_none(row.get("days_burning")),
            parse_iso_datetime_or_none(row.get("status_updated_at")),
            parse_float_or_none(row.get("lat")),
            parse_float_or_none(row.get("lon")),
            clean(row.get("formatted_address")) or None,
            clean(row.get("place_id")) or None,
            clean(row.get("geocode_query")) or None,
            parse_iso_datetime_or_none(row.get("geocoded_at")),
            clean(row.get("status")) or None,
            clean(row.get("raw")) or None,
            clean(row.get("source")) or LIVE_PAGE_SOURCE,
            clean(row.get("source_account")) or None,
            clean(row.get("source_location")) or None,
            clean(row.get("source_post_id")) or None,
            clean(row.get("source_url")) or None,
            clean(row.get("fireservice_incident_id")) or None,
            clean(row.get("coordinate_source")) or None,
        )
        for row in rows
    ]

    cur = conn.cursor()
    execute_values(
        cur,
        f"""
        INSERT INTO {CURRENT_FIRES_TABLE} (
          incident_key,
          first_seen_at,
          last_seen_at,
          is_current,
          category,
          region,
          regional_unit,
          municipality_key,
          municipality_normalized_value,
          municipality_raw,
          fuel_type,
          start_date,
          days_burning,
          status_updated_at,
          lat,
          lon,
          formatted_address,
          place_id,
          geocode_query,
          geocoded_at,
          status,
          raw,
          source,
          source_account,
          source_location,
          source_post_id,
          source_url,
          fireservice_incident_id,
          coordinate_source
        ) VALUES %s
        ON CONFLICT (incident_key) DO UPDATE SET
          first_seen_at = EXCLUDED.first_seen_at,
          last_seen_at = EXCLUDED.last_seen_at,
          is_current = EXCLUDED.is_current,
          category = EXCLUDED.category,
          region = EXCLUDED.region,
          regional_unit = EXCLUDED.regional_unit,
          municipality_key = EXCLUDED.municipality_key,
          municipality_normalized_value = EXCLUDED.municipality_normalized_value,
          municipality_raw = EXCLUDED.municipality_raw,
          fuel_type = EXCLUDED.fuel_type,
          start_date = EXCLUDED.start_date,
          days_burning = EXCLUDED.days_burning,
          status_updated_at = EXCLUDED.status_updated_at,
          lat = EXCLUDED.lat,
          lon = EXCLUDED.lon,
          formatted_address = EXCLUDED.formatted_address,
          place_id = EXCLUDED.place_id,
          geocode_query = EXCLUDED.geocode_query,
          geocoded_at = EXCLUDED.geocoded_at,
          status = EXCLUDED.status,
          raw = EXCLUDED.raw,
          source = EXCLUDED.source,
          source_account = EXCLUDED.source_account,
          source_location = EXCLUDED.source_location,
          source_post_id = EXCLUDED.source_post_id,
          source_url = EXCLUDED.source_url,
          fireservice_incident_id = EXCLUDED.fireservice_incident_id,
          coordinate_source = EXCLUDED.coordinate_source
        """,
        payload,
    )
    if commit:
        conn.commit()
    cur.close()


def sync_current_fire_coordinates_from_firms(conn, *, commit: bool = True) -> int:
    cur = conn.cursor()
    cur.execute("SELECT public.sync_current_fire_coordinates_from_firms()")
    result = cur.fetchone()
    if commit:
        conn.commit()
    cur.close()
    return int(result[0] or 0) if result else 0


def ensure_feed_schema(conn) -> None:
    """Require the reviewed migration; never silently upgrade the live database."""
    with conn.cursor() as cur:
        cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'current_fires'")
        columns = {row[0] for row in cur.fetchall()}
        cur.execute("SELECT pg_get_functiondef('public.sync_current_fire_coordinates_from_firms()'::regprocedure)")
        definition = cur.fetchone()[0]
    if not {"fireservice_incident_id", "coordinate_source"} <= columns or "coordinate_source" not in definition:
        raise RuntimeError("Apply sql/071_current_fires_json_feed.sql before updating current fires")


def changed_incidents(rows: list[dict], existing_rows: list[dict]) -> list[dict]:
    previous = {row["incident_key"]: normalize_existing_incident_row(row) for row in existing_rows}
    return [row for row in rows if row["incident_key"] not in previous or any(
        clean(value) != clean(previous[row["incident_key"]].get(field)) for field, value in row.items()
    )]


def run_x_fallback(db_path: str | None) -> int:
    try:
        from fetch_pyrosvestiki_fires import main as fallback
    except ModuleNotFoundError:
        from src.fetch_pyrosvestiki_fires import main as fallback
    return fallback(["--db-path", db_path] if db_path else [])


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Collect the forest bucket from the Fire Service JSON feed")
    p.add_argument("--url", default=URL, help="JSON feed URL override")
    p.add_argument("--db-path", default=None, help="Optional DATABASE_URL override")
    p.add_argument("--google-geocoding-api-key", default=None, help="Google Geocoding API key override")
    p.add_argument("--skip-geocoding", action="store_true", help="Skip Google fallback for missing feed coordinates")
    p.add_argument("--disable-x-fallback", action="store_true", help="Do not use @pyrosvestiki on feed network/HTTP failure")
    p.add_argument("--dry-run", action="store_true", help="Read-only preview; never calls Google/OpenAI or writes data")
    args = p.parse_args(argv)
    conn = None
    use_x_fallback = False
    try:
        conn = psycopg2.connect(resolve_database_url(args.db_path), connect_timeout=15)
        conn.set_session(readonly=args.dry_run)
        existing_rows = load_existing_incidents_db(conn)
        now = datetime.now(timezone.utc)
        payload, etag = fetch_feed(args.url, stored_feed_etag(existing_rows, args.url, now))
        if payload is None:
            print("Fire Service feed unchanged (HTTP 304); no database writes.")
            return 0
        observed_at = datetime.now(timezone.utc)
        events = parse_feed(payload, observed_at, url=args.url, etag=etag)
        reject_older_snapshot(payload, existing_rows, args.url)
        if not args.dry_run:
            ensure_feed_schema(conn)
        lookup = load_db_municipality_normalized_lookup(conn)
        events = enrich_events_with_municipalities(events, lookup)
        existing_rows = refresh_existing_municipality_fields(existing_rows, lookup)
        if not args.skip_geocoding and not args.dry_run:
            events = geolocate_events(events, args.google_geocoding_api_key, observed_at, existing_rows)
        merged = merge_feed_incidents(events, existing_rows, observed_at)
        changes = changed_incidents(merged, existing_rows)
        if args.dry_run:
            print(json.dumps({
                "dry_run": True, "generated_at": payload["generated_at"],
                "forest_incidents": len(events),
                "active_in_feed": sum(event["is_current"] == "true" for event in events),
                "database_writes": 0,
                "planned_changes": [{field: row.get(field) for field in (
                    "incident_key", "fireservice_incident_id", "municipality_raw", "status", "is_current", "lat", "lon", "coordinate_source"
                )} for row in changes],
            }, ensure_ascii=False, indent=2))
            return 0
        upsert_current_fires(conn, changes, commit=False)
        synced = sync_current_fire_coordinates_from_firms(conn, commit=False)
        conn.commit()
        print(f"Collected {len(events)} forest incident(s); wrote {len(changes)} changed incident(s); FIRMS coordinates updated: {synced}.")
        return 0
    except FeedUnavailable as exc:
        print(f"WARNING: {exc}", file=sys.stderr)
        use_x_fallback = not args.disable_x_fallback and not args.dry_run
    except Exception as exc:
        print(f"ERROR: current fires update stopped: {exc}", file=sys.stderr)
    finally:
        if conn is not None:
            conn.rollback()
            conn.close()
    return run_x_fallback(args.db_path) if use_x_fallback else 2


if __name__ == "__main__":
    raise SystemExit(main())
