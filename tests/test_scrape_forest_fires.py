from __future__ import annotations

import importlib.util
from datetime import date, datetime
from pathlib import Path
from copy import deepcopy
from datetime import timedelta, timezone
from unittest.mock import MagicMock

import pytest


MODULE_PATH = Path(__file__).resolve().parents[1] / "src" / "scrape_forest_fires.py"
SPEC = importlib.util.spec_from_file_location("scrape_forest_fires", MODULE_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC is not None and SPEC.loader is not None
SPEC.loader.exec_module(MODULE)


def test_resolve_municipality_from_municipality_and_settlement():
    resolved = MODULE.resolve_municipality("ΑΓΡΙΝΙΟΥ - ΝΕΑΠΟΛΗΣ", "ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ")
    assert resolved["municipality_key"] == "9123"
    assert resolved["municipality_normalized_value"] == "ΑΓΡΙΝΙΟΥ"
    assert resolved["municipality_raw"] == "ΑΓΡΙΝΙΟΥ - ΝΕΑΠΟΛΗΣ"


def test_resolve_municipality_with_hyphenated_municipality_name():
    resolved = MODULE.resolve_municipality("ΠΑΠΑΓΟΥ - ΧΟΛΑΡΓΟΥ - ΠΑΠΑΓΟΥ", "ΑΤΤΙΚΗΣ")
    assert resolved["municipality_key"] == "9175"
    assert resolved["municipality_normalized_value"] == "ΠΑΠΑΓΟΥ - ΧΟΛΑΡΓΟΥ"
    assert resolved["municipality_raw"] == "ΠΑΠΑΓΟΥ - ΧΟΛΑΡΓΟΥ - ΠΑΠΑΓΟΥ"


def test_resolve_municipality_prefers_exact_canonical_match_when_alias_is_ambiguous():
    resolved = MODULE.resolve_municipality("ΔΕΛΦΩΝ", "ΣΤΕΡΕΑΣ ΕΛΛΑΔΑΣ")
    assert resolved["municipality_key"] == "9165"
    assert resolved["municipality_normalized_value"] == "ΔΕΛΦΩΝ"
    assert resolved["municipality_raw"] == "ΔΕΛΦΩΝ"


def test_refresh_existing_municipality_fields_backfills_unmapped_rows():
    refreshed = MODULE.refresh_existing_municipality_fields(
        [{
            "incident_key": "inc_3",
            "region": "ΣΤΕΡΕΑΣ ΕΛΛΑΔΑΣ",
            "municipality_key": "",
            "municipality_normalized_value": "ΔΕΛΦΩΝ - ΙΤΕΑΣ",
            "municipality_raw": "ΔΕΛΦΩΝ - ΙΤΕΑΣ",
        }],
        {"9165": "ΔΕΛΦΩΝ"},
    )

    assert refreshed[0]["municipality_key"] == "9165"
    assert refreshed[0]["municipality_normalized_value"] == "ΔΕΛΦΩΝ"
    assert refreshed[0]["municipality_raw"] == "ΔΕΛΦΩΝ - ΙΤΕΑΣ"


def test_compute_days_burning_is_calendar_inclusive():
    assert MODULE.compute_days_burning("21/04/2026", date(2026, 4, 21)) == "1"
    assert MODULE.compute_days_burning("20/04/2026", date(2026, 4, 21)) == "2"
    assert MODULE.compute_days_burning("", date(2026, 4, 21)) == ""


def test_compute_status_updated_at_from_relative_greek_text():
    scraped_at = datetime(2026, 4, 21, 10, 5, 23)
    raw = "ΠΕΡΙΦΕΡΕΙΑ ΘΕΣΣΑΛΙΑΣ Τελευταία Ενημέρωση πριν από 17 λεπτά"
    assert MODULE.compute_status_updated_at(raw, scraped_at) == "2026-04-21T09:48:23"


def test_build_geocode_query_prefers_specific_fire_location_parts():
    query = MODULE.build_geocode_query({
        "municipality_raw": "ΜΑΡΩΝΕΙΑΣ - ΣΑΠΩΝ - ΜΑΡΩΝΕΙΑΣ",
        "region": "ΑΝΑΤΟΛΙΚΗΣ ΜΑΚΕΔΟΝΙΑΣ ΚΑΙ ΘΡΑΚΗΣ",
    })

    assert query == "ΜΑΡΩΝΕΙΑΣ, ΣΑΠΩΝ, ΑΝΑΤΟΛΙΚΗΣ ΜΑΚΕΔΟΝΙΑΣ ΚΑΙ ΘΡΑΚΗΣ, Ελλάδα"


def test_geolocate_events_adds_google_geocoding_fields(monkeypatch):
    def fake_geolocate_point(query, api_key):
        assert api_key == "test-key"
        assert query == "ΠΑΝΑΙΤΩΛΙΚΟΥ, ΑΓΡΙΝΙΟΥ, ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ, Ελλάδα"
        return {
            "lat": 38.612345,
            "lon": 21.412345,
            "formatted_address": "Παναιτωλικό, Ελλάδα",
            "place_id": "place-1",
        }

    monkeypatch.setattr(MODULE, "geolocate_point", fake_geolocate_point)
    scraped_at = datetime(2026, 6, 28, 9, 0, 0)
    rows = MODULE.geolocate_events([{
        "municipality_raw": "ΑΓΡΙΝΙΟΥ - ΠΑΝΑΙΤΩΛΙΚΟΥ",
        "region": "ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ",
    }], "test-key", scraped_at)

    assert rows[0]["lat"] == 38.612345
    assert rows[0]["lon"] == 21.412345
    assert rows[0]["formatted_address"] == "Παναιτωλικό, Ελλάδα"
    assert rows[0]["place_id"] == "place-1"
    assert rows[0]["geocode_query"] == "ΠΑΝΑΙΤΩΛΙΚΟΥ, ΑΓΡΙΝΙΟΥ, ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ, Ελλάδα"
    assert rows[0]["geocoded_at"] == "2026-06-28T09:00:00"


def test_geolocate_events_skips_ended_rows(monkeypatch):
    def fail_geolocate_point(query, api_key):
        raise AssertionError("ended rows should not be geocoded")

    monkeypatch.setattr(MODULE, "geolocate_point", fail_geolocate_point)
    rows = MODULE.geolocate_events([{
        "municipality_raw": "ΑΓΡΙΝΙΟΥ - ΠΑΝΑΙΤΩΛΙΚΟΥ",
        "region": "ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ",
        "status": "ΛΗΞΗ",
    }], "test-key", datetime(2026, 6, 28, 9, 0, 0))

    assert rows[0]["lat"] is None
    assert rows[0]["lon"] is None
    assert rows[0]["geocode_query"] == "ΠΑΝΑΙΤΩΛΙΚΟΥ, ΑΓΡΙΝΙΟΥ, ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ, Ελλάδα"
    assert rows[0]["geocoded_at"] == ""


def test_geolocate_events_reuses_existing_coordinates(monkeypatch):
    def fail_geolocate_point(query, api_key):
        raise AssertionError("events with existing lat/lon should not be geocoded")

    monkeypatch.setattr(MODULE, "geolocate_point", fail_geolocate_point)
    existing = [{
        "incident_key": MODULE.build_incident_key(
            "||".join([
                MODULE.normalize_identity_value("ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ"),
                MODULE.normalize_region_value("ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ"),
                "9123",
                MODULE.normalize_municipality_value("ΑΓΡΙΝΙΟΥ"),
                MODULE.normalize_municipality_value("ΑΓΡΙΝΙΟΥ - ΠΑΝΑΙΤΩΛΙΚΟΥ"),
                MODULE.normalize_identity_value("ΔΑΣΙΚΗ ΕΚΤΑΣΗ"),
            ]),
            "28/06/2026",
        ),
        "first_seen_at": "2026-06-28T08:00:00",
        "last_seen_at": "2026-06-28T08:30:00",
        "is_current": "true",
        "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
        "region": "ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ",
        "regional_unit": "",
        "municipality_key": "9123",
        "municipality_normalized_value": "ΑΓΡΙΝΙΟΥ",
        "municipality_raw": "ΑΓΡΙΝΙΟΥ - ΠΑΝΑΙΤΩΛΙΚΟΥ",
        "fuel_type": "ΔΑΣΙΚΗ ΕΚΤΑΣΗ",
        "start": "28/06/2026",
        "days_burning": "1",
        "status_updated_at": "2026-06-28T08:25:00",
        "lat": "38.612345",
        "lon": "21.412345",
        "formatted_address": "Παναιτωλικό, Ελλάδα",
        "place_id": "place-1",
        "geocode_query": "ΠΑΝΑΙΤΩΛΙΚΟΥ, ΑΓΡΙΝΙΟΥ, ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ, Ελλάδα",
        "geocoded_at": "2026-06-28T08:20:00",
        "status": "ΣΕ ΕΞΕΛΙΞΗ",
        "raw": "old raw",
    }]

    rows = MODULE.geolocate_events([{
        "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
        "region": "ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ",
        "regional_unit": "",
        "municipality_key": "9123",
        "municipality_normalized_value": "ΑΓΡΙΝΙΟΥ",
        "municipality_raw": "ΑΓΡΙΝΙΟΥ - ΠΑΝΑΙΤΩΛΙΚΟΥ",
        "fuel_type": "ΔΑΣΙΚΗ ΕΚΤΑΣΗ",
        "start": "28/06/2026",
        "status": "ΣΕ ΕΞΕΛΙΞΗ",
    }], None, datetime(2026, 6, 28, 9, 0, 0), existing)

    assert rows[0]["lat"] == "38.612345"
    assert rows[0]["lon"] == "21.412345"
    assert rows[0]["formatted_address"] == "Παναιτωλικό, Ελλάδα"
    assert rows[0]["place_id"] == "place-1"
    assert rows[0]["geocode_query"] == "ΠΑΝΑΙΤΩΛΙΚΟΥ, ΑΓΡΙΝΙΟΥ, ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ, Ελλάδα"
    assert rows[0]["geocoded_at"] == "2026-06-28T08:20:00"


def test_merge_updates_existing_incident_when_closure_row_has_no_start():
    existing = [{
        "incident_key": "inc_1",
        "first_seen_at": "2026-04-20T09:00:00",
        "last_seen_at": "2026-04-20T09:00:00",
        "is_current": "true",
        "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
        "region": "ΘΕΣΣΑΛΙΑΣ",
        "regional_unit": "",
        "municipality_key": "9105",
        "municipality_normalized_value": "ΒΟΛΟΥ",
        "municipality_raw": "ΒΟΛΟΥ - ΝΕΑΣ ΙΩΝΙΑΣ",
        "fuel_type": "ΓΕΩΡΓΙΚΗ ΕΚΤΑΣΗ",
        "start": "20/04/2026",
        "days_burning": "1",
        "status_updated_at": "2026-04-20T08:55:00",
        "lat": "39.361",
        "lon": "22.942",
        "formatted_address": "Βόλος, Ελλάδα",
        "place_id": "old-place",
        "geocode_query": "ΝΕΑΣ ΙΩΝΙΑΣ, ΒΟΛΟΥ, ΘΕΣΣΑΛΙΑΣ, Ελλάδα",
        "geocoded_at": "2026-04-20T08:58:00",
        "status": "ΠΛΗΡΗΣ ΕΛΕΓΧΟΣ",
        "raw": "old raw",
    }]
    merged = MODULE.merge_with_existing([{
        "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
        "region": "ΘΕΣΣΑΛΙΑΣ",
        "regional_unit": "",
        "municipality_key": "9105",
        "municipality_normalized_value": "ΒΟΛΟΥ",
        "municipality_raw": "ΒΟΛΟΥ - ΝΕΑΣ ΙΩΝΙΑΣ",
        "fuel_type": "ΓΕΩΡΓΙΚΗ ΕΚΤΑΣΗ",
        "start": "",
        "status": "ΛΗΞΗ",
        "raw": "ΠΕΡΙΦΕΡΕΙΑ ΘΕΣΣΑΛΙΑΣ Τελευταία Ενημέρωση πριν από 3 λεπτά",
    }], existing, datetime(2026, 4, 21, 10, 5, 23))

    assert len(merged) == 1
    assert merged[0]["incident_key"] == "inc_1"
    assert merged[0]["first_seen_at"] == "2026-04-20T09:00:00"
    assert merged[0]["start"] == "20/04/2026"
    assert merged[0]["days_burning"] == "2"
    assert merged[0]["status"] == "ΛΗΞΗ"
    assert merged[0]["is_current"] == "true"
    assert merged[0]["lat"] == "39.361"
    assert merged[0]["lon"] == "22.942"
    assert merged[0]["formatted_address"] == "Βόλος, Ελλάδα"
    assert merged[0]["place_id"] == "old-place"
    assert merged[0]["geocode_query"] == "ΝΕΑΣ ΙΩΝΙΑΣ, ΒΟΛΟΥ, ΘΕΣΣΑΛΙΑΣ, Ελλάδα"
    assert merged[0]["geocoded_at"] == "2026-04-20T08:58:00"


def test_merge_uses_new_geocoding_fields_when_present():
    existing = [{
        "incident_key": "inc_geo",
        "first_seen_at": "2026-04-20T09:00:00",
        "last_seen_at": "2026-04-20T09:00:00",
        "is_current": "true",
        "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
        "region": "ΘΕΣΣΑΛΙΑΣ",
        "regional_unit": "",
        "municipality_key": "9105",
        "municipality_normalized_value": "ΒΟΛΟΥ",
        "municipality_raw": "ΒΟΛΟΥ - ΝΕΑΣ ΙΩΝΙΑΣ",
        "fuel_type": "ΓΕΩΡΓΙΚΗ ΕΚΤΑΣΗ",
        "start": "20/04/2026",
        "days_burning": "1",
        "status_updated_at": "2026-04-20T08:55:00",
        "lat": "39.361",
        "lon": "22.942",
        "formatted_address": "old",
        "place_id": "old-place",
        "geocode_query": "old query",
        "geocoded_at": "2026-04-20T08:58:00",
        "status": "ΠΛΗΡΗΣ ΕΛΕΓΧΟΣ",
        "raw": "old raw",
    }]
    merged = MODULE.merge_with_existing([{
        "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
        "region": "ΘΕΣΣΑΛΙΑΣ",
        "regional_unit": "",
        "municipality_key": "9105",
        "municipality_normalized_value": "ΒΟΛΟΥ",
        "municipality_raw": "ΒΟΛΟΥ - ΝΕΑΣ ΙΩΝΙΑΣ",
        "fuel_type": "ΓΕΩΡΓΙΚΗ ΕΚΤΑΣΗ",
        "start": "20/04/2026",
        "status": "ΣΕ ΕΞΕΛΙΞΗ",
        "lat": 39.362,
        "lon": 22.943,
        "formatted_address": "new",
        "place_id": "new-place",
        "geocode_query": "new query",
        "geocoded_at": "2026-04-21T10:00:00",
        "raw": "ΠΕΡΙΦΕΡΕΙΑ ΘΕΣΣΑΛΙΑΣ Τελευταία Ενημέρωση πριν από 3 λεπτά",
    }], existing, datetime(2026, 4, 21, 10, 5, 23))

    assert merged[0]["lat"] == 39.362
    assert merged[0]["lon"] == 22.943
    assert merged[0]["formatted_address"] == "new"
    assert merged[0]["place_id"] == "new-place"
    assert merged[0]["geocode_query"] == "new query"
    assert merged[0]["geocoded_at"] == "2026-04-21T10:00:00"


def test_merge_preserves_old_incident_when_not_in_latest_scrape():
    existing = [{
        "incident_key": "inc_2",
        "first_seen_at": "2026-04-19T09:00:00",
        "last_seen_at": "2026-04-20T09:00:00",
        "is_current": "true",
        "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
        "region": "ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ",
        "regional_unit": "",
        "municipality_key": "9123",
        "municipality_normalized_value": "ΑΓΡΙΝΙΟΥ",
        "municipality_raw": "ΑΓΡΙΝΙΟΥ - ΝΕΑΠΟΛΗΣ",
        "fuel_type": "ΚΑΛΑΜΙΑ - ΒΑΛΤΟΙ",
        "start": "19/04/2026",
        "days_burning": "2",
        "status_updated_at": "2026-04-20T08:55:00",
        "status": "ΣΕ ΕΞΕΛΙΞΗ",
        "raw": "old raw",
    }]
    merged = MODULE.merge_with_existing([], existing, datetime(2026, 4, 21, 10, 5, 23))

    assert len(merged) == 1
    assert merged[0]["incident_key"] == "inc_2"
    assert merged[0]["is_current"] == "false"
    assert merged[0]["status"] == "ΛΗΞΗ"
    assert merged[0]["last_seen_at"] == "2026-04-20T09:00:00"


def test_merge_keeps_newer_active_duplicate_over_stale_closed_row():
    existing = [{
        "incident_key": MODULE.build_incident_key(
            "||".join([
                MODULE.normalize_identity_value("ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ"),
                MODULE.normalize_region_value("ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ"),
                "9141",
                MODULE.normalize_municipality_value("ΠΥΡΓΟΥ"),
                MODULE.normalize_municipality_value("ΠΥΡΓΟΥ - ΒΩΛΑΚΟΣ"),
                MODULE.normalize_identity_value("ΚΑΛΑΜΙΑ - ΒΑΛΤΟΙ"),
            ]),
            "24/04/2026",
        ),
        "first_seen_at": "2026-04-24T09:45:00",
        "last_seen_at": "2026-04-24T10:00:00",
        "is_current": "true",
        "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
        "region": "ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ",
        "regional_unit": "",
        "municipality_key": "9141",
        "municipality_normalized_value": "ΠΥΡΓΟΥ",
        "municipality_raw": "ΠΥΡΓΟΥ - ΒΩΛΑΚΟΣ",
        "fuel_type": "ΚΑΛΑΜΙΑ - ΒΑΛΤΟΙ",
        "start": "24/04/2026",
        "days_burning": "1",
        "status_updated_at": "2026-04-24T09:58:00",
        "status": "ΛΗΞΗ",
        "raw": "old raw",
    }]
    current_events = [
        {
            "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
            "region": "ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ",
            "regional_unit": "",
            "municipality_key": "9141",
            "municipality_normalized_value": "ΠΥΡΓΟΥ",
            "municipality_raw": "ΠΥΡΓΟΥ - ΒΩΛΑΚΟΣ",
            "fuel_type": "ΚΑΛΑΜΙΑ - ΒΑΛΤΟΙ",
            "start": "24/04/2026",
            "status": "ΜΕΡΙΚΟΣ ΕΛΕΓΧΟΣ",
            "raw": "ΠΕΡΙΦΕΡΕΙΑ ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ Δ. ΠΥΡΓΟΥ - ΒΩΛΑΚΟΣ ΚΑΛΑΜΙΑ - ΒΑΛΤΟΙ ΕΝΑΡΞΗ 24/04/2026 ΜΕΡΙΚΟΣ ΕΛΕΓΧΟΣ 24/04/2026 Τελευταία Ενημέρωση πριν από 8 λεπτά",
        },
        {
            "category": "ΔΑΣΙΚΕΣ ΠΥΡΚΑΓΙΕΣ",
            "region": "ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ",
            "regional_unit": "",
            "municipality_key": "9141",
            "municipality_normalized_value": "ΠΥΡΓΟΥ",
            "municipality_raw": "ΠΥΡΓΟΥ - ΒΩΛΑΚΟΣ",
            "fuel_type": "ΚΑΛΑΜΙΑ - ΒΑΛΤΟΙ",
            "start": "",
            "status": "ΛΗΞΗ",
            "raw": "ΠΕΡΙΦΕΡΕΙΑ ΔΥΤΙΚΗΣ ΕΛΛΑΔΑΣ Δ. ΠΥΡΓΟΥ - ΒΩΛΑΚΟΣ ΚΑΛΑΜΙΑ - ΒΑΛΤΟΙ Τελευταία Ενημέρωση πριν από 1 ώρα",
        },
    ]

    merged = MODULE.merge_with_existing(current_events, existing, datetime(2026, 4, 24, 11, 1, 0))

    assert len(merged) == 1
    assert merged[0]["incident_key"] == existing[0]["incident_key"]
    assert merged[0]["is_current"] == "true"
    assert merged[0]["status"] == "ΜΕΡΙΚΟΣ ΕΛΕΓΧΟΣ"
    assert merged[0]["status_updated_at"] == "2026-04-24T10:53:00"


NOW = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)


def feed_payload(status="3"):
    return {
        "generated_at": "2026-12-11 11:59:18",
        "buckets": {"forest": [{
            "symban_id": "1483347", "statusid": status,
            "dhmos": "ΙΕΡΑΠΕΤΡΑΣ", "per_xwr": "ΜΑΚΡΥ ΓΙΑΛΟΥ",
            "perio": "ΠΕΡΙΦΕΡΕΙΑ ΚΡΗΤΗΣ", "hmsym": "11/12/2026",
            "incidentsubtype": "ΥΠΟΛΕΙΜΜΑΤΑ ΚΑΛΛΙΕΡΓΕΙΩΝ",
            "locationdescription": "Τοποθεσία από την πηγή",
            "last_update_datetime": "2026-12-11 09:48:09",
            "latitude": "35.0180793041356", "longitude": "25.6713471349203", "ps": "160",
        }], "urban": [{"statusid": "7"}], "help": [{"statusid": "2"}]},
    }


def feed_events(payload=None):
    return MODULE.enrich_events_with_municipalities(MODULE.parse_feed(payload or feed_payload(), NOW, etag='"test"'))


@pytest.mark.parametrize("code,status,current", [
    ("3", "ΣΕ ΕΞΕΛΙΞΗ", "true"), ("4", "ΜΕΡΙΚΟΣ ΕΛΕΓΧΟΣ", "true"),
    ("5", "ΠΛΗΡΗΣ ΕΛΕΓΧΟΣ", "true"), ("6", "ΛΗΞΗ", "false"),
])
def test_feed_statuses_and_original_evidence(code, status, current):
    payload = feed_payload(code)
    events = feed_events(payload)
    assert len(events) == 1
    event = events[0]
    assert (event["status"], event["is_current"]) == (status, current)
    assert event["incident_key"] == "fireservice-1483347"
    assert event["municipality_raw"] == "ΙΕΡΑΠΕΤΡΑΣ"
    assert event["regional_unit"] == ""
    assert event["region"] == "ΚΡΗΤΗΣ"
    assert event["status_updated_at"] == "2026-12-11T07:48:09+00:00"
    assert event["coordinate_source"] == "fireservice_feed"
    assert MODULE.json.loads(event["raw"])["incident"] == payload["buckets"]["forest"][0]


def test_source_times_use_greek_summer_time():
    assert MODULE.source_datetime("2026-07-11 12:00:00") == datetime(2026, 7, 11, 9, tzinfo=timezone.utc)


@pytest.mark.parametrize("mutation", [
    lambda p: p.pop("buckets"),
    lambda p: p["buckets"].pop("forest"),
    lambda p: p["buckets"].update(forest=None),
    lambda p: p.update(generated_at="2026-12-11 10:00:00"),
    lambda p: p.update(generated_at="2026-12-11 13:00:00"),
    lambda p: p["buckets"]["forest"][0].update(statusid="9"),
    lambda p: p["buckets"]["forest"][0].update(symban_id=""),
    lambda p: p["buckets"]["forest"][0].update(hmsym="12/12/2026"),
    lambda p: p["buckets"]["forest"][0].update(last_update_datetime="invalid"),
    lambda p: p["buckets"]["forest"].append(deepcopy(p["buckets"]["forest"][0])),
])
def test_feed_rejects_incomplete_or_invalid_snapshots(mutation):
    payload = feed_payload()
    mutation(payload)
    with pytest.raises((ValueError, TypeError)):
        MODULE.parse_feed(payload, NOW)


@pytest.mark.parametrize("lat,lon", [("NaN", "25"), ("35", "inf"), ("91", "25"), ("35", "181"), ("", "25"), ("0", "0")])
def test_invalid_coordinate_pair_is_left_for_fallback(lat, lon):
    payload = feed_payload()
    payload["buckets"]["forest"][0].update(latitude=lat, longitude=lon)
    event = feed_events(payload)[0]
    assert event["lat"] is None and event["lon"] is None
    assert not event["coordinate_source"]


def test_native_feed_coordinates_never_call_google(monkeypatch):
    monkeypatch.setattr(MODULE, "geolocate_point", lambda *a, **k: pytest.fail("Google must not be called"))
    events = feed_events()
    assert MODULE.geolocate_events(events, None, NOW) == events


def test_feed_id_survives_changes_to_location_type_and_status():
    previous = MODULE.merge_feed_incidents(feed_events(), [], NOW - timedelta(minutes=5))
    payload = feed_payload("4")
    payload["buckets"]["forest"][0].update(dhmos="ΑΓΡΙΝΙΟΥ", incidentsubtype="ΔΑΣΙΚΗ ΕΚΤΑΣΗ")
    result = MODULE.merge_feed_incidents(feed_events(payload), previous, NOW)
    assert len(result) == 1
    assert result[0]["incident_key"] == previous[0]["incident_key"]
    assert result[0]["first_seen_at"] == previous[0]["first_seen_at"]
    assert result[0]["status"] == "ΜΕΡΙΚΟΣ ΕΛΕΓΧΟΣ"


def test_unique_legacy_match_preserves_primary_key_and_first_seen():
    previous = MODULE.merge_feed_incidents(feed_events(), [], NOW - timedelta(minutes=5))
    previous[0].update(incident_key="legacy-key-linked-to-112", fireservice_incident_id="")
    result = MODULE.merge_feed_incidents(feed_events(), previous, NOW)
    assert len(result) == 1
    assert result[0]["incident_key"] == "legacy-key-linked-to-112"
    assert result[0]["fireservice_incident_id"] == "1483347"
    assert result[0]["first_seen_at"] == previous[0]["first_seen_at"]


def test_ambiguous_legacy_matches_are_never_combined():
    previous = MODULE.merge_feed_incidents(feed_events(), [], NOW - timedelta(minutes=5))
    previous[0].update(incident_key="legacy", fireservice_incident_id="")
    payload = feed_payload()
    second = deepcopy(payload["buckets"]["forest"][0])
    second["symban_id"] = "1483348"
    payload["buckets"]["forest"].append(second)
    result = {row["incident_key"]: row for row in MODULE.merge_feed_incidents(feed_events(payload), previous, NOW)}
    assert result["legacy"]["status"] == "ΛΗΞΗ"
    assert result["fireservice-1483347"]["is_current"] == "true"
    assert result["fireservice-1483348"]["is_current"] == "true"


def test_valid_empty_forest_ends_missing_incidents_without_erasing_provenance():
    previous = MODULE.merge_feed_incidents(feed_events(), [], NOW - timedelta(minutes=5))
    previous[0].update(source="fireservice_x", source_post_id="123", source_url="https://x.com/pyrosvestiki/status/123")
    original = deepcopy(previous[0])
    payload = feed_payload()
    payload["buckets"]["forest"] = []
    events = MODULE.parse_feed(payload, NOW)
    result = MODULE.merge_feed_incidents(events, previous, NOW)[0]
    assert result["status"] == "ΛΗΞΗ" and result["is_current"] == "false"
    for key in ("last_seen_at", "raw", "source", "source_post_id", "source_url", "lat", "lon"):
        assert MODULE.clean(result[key]) == MODULE.clean(original[key])


def test_missing_coordinates_retain_previous_native_pair():
    previous = MODULE.merge_feed_incidents(feed_events(), [], NOW - timedelta(minutes=5))
    payload = feed_payload()
    payload["buckets"]["forest"][0].update(latitude="", longitude="")
    result = MODULE.merge_feed_incidents(feed_events(payload), previous, NOW)[0]
    assert float(result["lat"]) == previous[0]["lat"]
    assert result["coordinate_source"] == "fireservice_feed"


def test_etag_is_reused_only_for_a_recent_committed_snapshot():
    previous = MODULE.merge_feed_incidents(feed_events(), [], NOW)
    assert MODULE.stored_feed_etag(previous, MODULE.URL, NOW) == '"test"'
    assert MODULE.stored_feed_etag(previous, MODULE.URL, NOW + timedelta(hours=1)) is None
    assert MODULE.stored_feed_etag(previous, "https://different.example/", NOW) is None
    previous[0]["source"] = "fireservice_x"
    assert MODULE.stored_feed_etag(previous, MODULE.URL, NOW) is None


def setup_main(monkeypatch, payload):
    conn = MagicMock()
    monkeypatch.setattr(MODULE.psycopg2, "connect", lambda *a, **k: conn)
    monkeypatch.setattr(MODULE, "resolve_database_url", lambda *a: "redacted")
    monkeypatch.setattr(MODULE, "load_existing_incidents_db", lambda *a: [])
    monkeypatch.setattr(MODULE, "load_db_municipality_normalized_lookup", lambda *a: {})
    monkeypatch.setattr(MODULE, "fetch_feed", lambda *a: (payload, '"test"'))
    monkeypatch.setattr(MODULE, "ensure_feed_schema", lambda *a: None)
    class Clock:
        @staticmethod
        def now(tz):
            return NOW
    monkeypatch.setattr(MODULE, "datetime", Clock)
    # Parsing uses datetime's standard constructors as well as now().
    Clock.fromisoformat = datetime.fromisoformat
    Clock.strptime = datetime.strptime
    writes = MagicMock()
    monkeypatch.setattr(MODULE, "upsert_current_fires", writes)
    return conn, writes


def test_dry_run_never_geocodes_or_writes(monkeypatch, capsys):
    conn, writes = setup_main(monkeypatch, feed_payload())
    monkeypatch.setattr(MODULE, "geolocate_events", lambda *a: pytest.fail("Dry run must not geocode"))
    assert MODULE.main(["--dry-run"]) == 0
    assert MODULE.json.loads(capsys.readouterr().out)["database_writes"] == 0
    conn.set_session.assert_called_once_with(readonly=True)
    writes.assert_not_called()
    conn.commit.assert_not_called()


def test_304_never_closes_or_writes_incidents(monkeypatch):
    conn, writes = setup_main(monkeypatch, None)
    assert MODULE.main([]) == 0
    writes.assert_not_called()
    conn.commit.assert_not_called()


def test_invalid_feed_stops_before_writes_and_does_not_call_x(monkeypatch):
    conn, writes = setup_main(monkeypatch, {"buckets": {"forest": []}})
    monkeypatch.setattr(MODULE, "run_x_fallback", lambda *a: pytest.fail("Invalid JSON must not trigger X"))
    assert MODULE.main([]) == 2
    writes.assert_not_called()
    conn.commit.assert_not_called()


def test_database_update_and_coordinate_sync_commit_together(monkeypatch):
    conn, writes = setup_main(monkeypatch, feed_payload())
    monkeypatch.setattr(MODULE, "sync_current_fire_coordinates_from_firms", lambda *a, **k: 0)
    assert MODULE.main([]) == 0
    assert writes.call_args.kwargs == {"commit": False}
    conn.commit.assert_called_once()


def test_sync_failure_rolls_back_incident_updates(monkeypatch):
    conn, writes = setup_main(monkeypatch, feed_payload())
    def fail(*a, **k):
        raise RuntimeError("sync failed")
    monkeypatch.setattr(MODULE, "sync_current_fire_coordinates_from_firms", fail)
    assert MODULE.main([]) == 2
    writes.assert_called_once()
    conn.commit.assert_not_called()
    conn.rollback.assert_called_once()


def test_older_snapshot_is_rejected_even_when_recent():
    previous = MODULE.merge_feed_incidents(feed_events(), [], NOW)
    payload = feed_payload()
    payload["generated_at"] = "2026-12-11 11:58:18"
    with pytest.raises(ValueError, match="older"):
        MODULE.reject_older_snapshot(payload, previous, MODULE.URL)


def test_forest_refresh_does_not_close_other_categories():
    previous = MODULE.merge_feed_incidents(feed_events(), [], NOW)
    previous[0]["category"] = "ΑΣΤΙΚΕΣ ΠΥΡΚΑΓΙΕΣ"
    result = MODULE.merge_feed_incidents([], previous, NOW)[0]
    assert result["is_current"] == "true"


def test_fetch_feed_304_uses_stored_etag(monkeypatch):
    response = MagicMock(status_code=304)
    get = MagicMock(return_value=response)
    monkeypatch.setattr(MODULE.requests, "get", get)
    assert MODULE.fetch_feed(etag='"stored"') == (None, '"stored"')
    assert get.call_args.kwargs["headers"]["If-None-Match"] == '"stored"'
    response.json.assert_not_called()


def test_fetch_feed_rejects_unsolicited_304(monkeypatch):
    monkeypatch.setattr(MODULE.requests, "get", lambda *a, **k: MagicMock(status_code=304))
    with pytest.raises(ValueError, match="304"):
        MODULE.fetch_feed()


@pytest.mark.parametrize("dry_run,disabled,should_fallback", [(False, False, True), (True, False, False), (False, True, False)])
def test_network_fallback_respects_dry_run_and_disable_flag(monkeypatch, dry_run, disabled, should_fallback):
    conn, writes = setup_main(monkeypatch, feed_payload())
    def fail(*a):
        raise MODULE.FeedUnavailable("offline")
    monkeypatch.setattr(MODULE, "fetch_feed", fail)
    fallback = MagicMock(return_value=0)
    monkeypatch.setattr(MODULE, "run_x_fallback", fallback)
    args = (["--dry-run"] if dry_run else []) + (["--disable-x-fallback"] if disabled else [])
    assert MODULE.main(args) == (0 if should_fallback else 2)
    assert bool(fallback.call_count) == should_fallback
    writes.assert_not_called()
    conn.commit.assert_not_called()


def test_migration_and_single_run_bundle_define_the_same_firms_function():
    root = Path(__file__).resolve().parents[1]
    migration = (root / "sql/071_current_fires_json_feed.sql").read_text()
    bundle = (root / "sql/900_frontend_api_setup.sql").read_text()
    def definition(text):
        return text.split("CREATE OR REPLACE FUNCTION public.sync_current_fire_coordinates_from_firms()", 1)[1].split("$$;", 1)[0]
    assert definition(migration) == definition(bundle)
