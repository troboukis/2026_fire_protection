#!/usr/bin/env python3
"""Read contract references in PDFs of new Diavgeia decisions before the import.

Candidates are decisions in data/2026_diavgeia.csv that are not in the database,
have a saved is_relevant=False and match no exclusion. Each PDF is read once;
its contract ADAM references are kept in state/diavgeia_candidate_contract_refs.csv
and the importer rematches them against the current contracts on every run
(src/diavgeia_contract_evidence.py). Failed reads are retried on later runs.
The database is only read.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ingest.stage2_load_erd import DIAV_CSV, diavgeia_source_is_excluded, load_existing_diavgeia_adas, t
from scripts import sync_diavgeia_contract_pdf_links as pdf_links
from src.diavgeia_contract_evidence import (
    CANDIDATE_REFS_CSV, read_candidate_refs, scan_entry, write_candidate_refs,
)
from src.filter_relevance import parse_saved_boolean
from src.map_copernicus_to_municipalities import resolve_database_url

MAX_ATTEMPTS = 3


def pending_candidates(diav: pd.DataFrame, existing_adas: set[str], cache: dict[str, dict]) -> pd.DataFrame:
    """Non-relevant, non-excluded new decisions without a usable PDF scan, newest first."""
    if diav.empty or "ada" not in diav.columns or "is_relevant" not in diav.columns:
        return diav.iloc[0:0]
    ada = diav["ada"].map(t)
    mask = ada.notna() & ~ada.isin(existing_adas) & diav["is_relevant"].map(parse_saved_boolean).eq(False)

    def unscanned(value: str | None) -> bool:
        row = cache.get(value or "")
        return row is None or (row.get("status") != "read" and int(row.get("attempts") or 0) < MAX_ATTEMPTS)

    mask &= ada.map(unscanned)
    candidates = diav.loc[mask].drop_duplicates("ada")
    if candidates.empty:
        return candidates
    candidates = candidates.loc[~candidates.apply(diavgeia_source_is_excluded, axis=1)]
    published = pd.to_datetime(candidates.get("publishTimestamp"), dayfirst=True, errors="coerce")
    return candidates.assign(_published=published).sort_values("_published", ascending=False).drop(columns="_published")


def decision_document(row: pd.Series) -> dict:
    return {
        "id": None, "ada": t(row.get("ada")), "document_url": t(row.get("documentUrl")),
        "subject": t(row.get("subject")), "status": t(row.get("status")),
        "version_comment": t(row.get("versionComment")),
        "source_type": "diavgeia", "source_id": t(row.get("ada")),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=300, help="Maximum PDFs to read in this run.")
    parser.add_argument("--output", type=Path, help="Folder for extracted PDF text.")
    parser.add_argument("--state", type=Path, default=CANDIDATE_REFS_CSV)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    if args.limit < 0:
        parser.error("--limit must be nonnegative")
    args.output = args.output or ROOT / "exports" / (
        "diavgeia-candidate-contract-refs-" + datetime.now().strftime("%Y%m%d-%H%M%S"))
    (args.output / "text").mkdir(parents=True, exist_ok=True)
    pdf_links.VERBOSE = args.verbose

    diav = pd.read_csv(DIAV_CSV, dtype=str, keep_default_na=False)
    conn = psycopg2.connect(resolve_database_url(None), connect_timeout=15)
    conn.set_session(readonly=True)
    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '60s'")
            existing = load_existing_diavgeia_adas(cur, diav)
    finally:
        conn.rollback()
        conn.close()

    cache = read_candidate_refs(args.state)
    candidates = pending_candidates(diav, existing, cache)
    batch = candidates.head(args.limit)
    print(f"Candidates without a PDF scan: {len(candidates)}. Reading now: {len(batch)}.", flush=True)
    read, failed = 0, 0
    try:
        for _, row in batch.iterrows():
            document = decision_document(row)
            previous = cache.get(document["ada"], {})
            attempts = int(previous.get("attempts") or 0) + 1
            record = pdf_links.read_document(document, args.output)
            checked_at = datetime.now(timezone.utc).isoformat()
            if record.get("status") == "read":
                cache[document["ada"]] = scan_entry(
                    (ref["reference"] for ref in record["references"]), checked_at, attempts)
                read += 1
            elif record.get("status") == "cancelled":
                break
            else:
                cache[document["ada"]] = {"status": "error", "references": "",
                                          "checked_at": checked_at, "attempts": str(attempts)}
                failed += 1
    finally:
        write_candidate_refs(cache, args.state)
    print(f"Read: {read}. Failed (retried later): {failed}. State: {args.state}", flush=True)


if __name__ == "__main__":
    main()
