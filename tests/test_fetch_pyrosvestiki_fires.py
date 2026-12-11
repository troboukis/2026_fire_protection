from __future__ import annotations

import importlib.util
import sys
from datetime import timezone
from pathlib import Path


MODULE_PATH = Path(__file__).resolve().parents[1] / "src" / "fetch_pyrosvestiki_fires.py"
SPEC = importlib.util.spec_from_file_location("fetch_pyrosvestiki_fires", MODULE_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC is not None and SPEC.loader is not None
sys.modules[SPEC.name] = MODULE
SPEC.loader.exec_module(MODULE)


def post(post_id: str, text: str, created_at: str, replied_to_id: str | None = None):
    return MODULE.XFirePost(
        post_id=post_id,
        text=text,
        created_at=created_at,
        replied_to_id=replied_to_id,
    )


def test_root_post_id_follows_reply_thread():
    root = post("100", "#Πυρκαγιά σε δασική έκταση στη Φλόκα", "2026-07-31T02:00:00Z")
    update = post("101", "Ενισχύθηκαν οι δυνάμεις στην #πυρκαγιά", "2026-07-31T04:00:00Z", "100")

    assert MODULE.root_post_id(update, {"100": root, "101": update}) == "100"


def test_likely_fire_post_uses_parent_context():
    root = post("100", "#Πυρκαγιά σε δασική έκταση στη Φλόκα", "2026-07-31T02:00:00Z")
    update = post("101", "Ενισχύθηκαν οι δυνάμεις", "2026-07-31T04:00:00Z", "100")

    assert MODULE.likely_fire_post(update, {"100": root, "101": update})
    rescue = post("200", "Διάσωση άνδρα από τάφρο", "2026-07-31T05:00:00Z")
    assert not MODULE.likely_fire_post(rescue, {"200": rescue})
    aggregate = post(
        "201",
        "37 αγροτοδασικές πυρκαγιές εκδηλώθηκαν το τελευταίο 24ωρο",
        "2026-07-31T05:00:00Z",
    )
    assert not MODULE.likely_fire_post(aggregate, {"201": aggregate})


def test_build_incidents_merges_reply_into_original_incident():
    root = post("100", "#Πυρκαγιά σε δασική έκταση στη Φλόκα", "2026-07-31T02:00:00Z")
    update = post(
        "101",
        "Υπό μερικό έλεγχο τέθηκε η #πυρκαγιά στη Φλόκα",
        "2026-07-31T04:00:00Z",
        "100",
    )
    common = {
        "is_forest_fire": True,
        "location_name": "Φλόκα",
        "regional_unit": "Αχαΐας",
        "region": "Δυτικής Ελλάδας",
        "municipality_or_context": "Ερυμάνθου",
        "geocode_query": "Φλόκα, Αχαΐα, Ελλάδα",
        "fuel_type": "ΔΑΣΙΚΗ ΕΚΤΑΣΗ",
        "municipality_key": "9142",
        "municipality_name": "ΕΡΥΜΑΝΘΟΥ",
        "geocoding": {
            "lat": 37.95,
            "lon": 21.75,
            "formatted_address": "Φλόκα Αχαΐας",
            "place_id": "place-1",
        },
    }
    incidents = MODULE.build_incidents(
        [root, update],
        {"100": root, "101": update},
        {
            "100": {**common, "status": "ΣΕ ΕΞΕΛΙΞΗ"},
            "101": {**common, "status": "ΜΕΡΙΚΟΣ ΕΛΕΓΧΟΣ"},
        },
    )

    assert len(incidents) == 1
    incident = incidents[0]
    assert incident["incident_key"] == "x-pyrosvestiki-100"
    assert incident["source_post_id"] == "101"
    assert incident["status"] == "ΜΕΡΙΚΟΣ ΕΛΕΓΧΟΣ"
    assert incident["is_current"] is True
    assert incident["source_location"] == "Φλόκα"
    assert incident["first_seen_at"].tzinfo == timezone.utc
    assert len(incident["raw_posts"]) == 2
