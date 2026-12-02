#!/usr/bin/env python3
"""Remove stored Diavgeia decisions that fail the current ingest relevance check.

Selection reviewed with the user on 2026-12-02:
- the subject contains no current relevance keyword (src/filter_relevance.py),
  or the decision matches an ingest exclusion (ingest/stage2_load_erd.py);
- except decisions linked to a KIMDIS contract (public.diavgeia_procurement)
  and decisions classified as prevention 0 or 1;
- a decision without a relevance keyword also stays when it cites, or is cited
  by, a contract in the database (the importer admits such new decisions too).

Before deleting, the stored PDF contract references of the removed decisions
are kept in state/diavgeia_candidate_contract_refs.csv, so the importer can
readmit one if its contract appears later without reading the PDF again.

The default mode is a read-only preview. --apply requires that exact preview and
writes a verified full backup before deleting. Run --apply only after the
ingest relevance check is deployed, otherwise the next ingest re-inserts them.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from psycopg2.extras import RealDictCursor

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ingest.stage2_load_erd import diavgeia_source_is_excluded
from scripts.delete_hospital_organization_records import capture, digest, read_rows, serialized, write_json
from scripts.delete_procurements_by_keywords import load_database_url
from src.diavgeia_contract_evidence import (
    CANDIDATE_REFS_CSV, load_contract_evidence, read_candidate_refs, scan_entry, write_candidate_refs,
)
from src.filter_relevance import RELEVANCE_KEYWORDS, build_keyword_specs, find_matching_keywords

KEYWORD_SPECS = build_keyword_specs(RELEVANCE_KEYWORDS)
RETAINED_PREVENTION_CLASSES = {0, 1}
RULE_FILES = (
    'scripts/delete_irrelevant_diavgeia_records.py',
    'src/filter_relevance.py',
    'src/keyword_exclusions.py',
    'src/diavgeia_relevance_rules.py',
    'src/organization_exclusions.py',
    'src/diavgeia_contract_evidence.py',
)


def removal_reason(decision: dict) -> str | None:
    """Why a stored decision fails the ingest check; None when it stays."""
    if decision.get('linked_to_contract') or decision.get('prevention') in RETAINED_PREVENTION_CLASSES:
        return None
    record = {**decision, 'decisionType': decision.get('diavgeia_document_type_decision_uid')}
    if diavgeia_source_is_excluded(record):
        return 'exclusion'
    if not find_matching_keywords(decision.get('subject'), KEYWORD_SPECS):
        return None if decision.get('cites_known_contract') else 'no_relevance_keyword'
    return None


def candidate_decisions(cur) -> list[dict]:
    rows = read_rows(cur, '''
        SELECT d.id, d.ada, d.subject, d.org, d.org_type, d.org_name_clean, d.organization,
               d.diavgeia_document_type_decision_uid, d.prevention, d.pdf_link_scan,
               EXISTS (SELECT 1 FROM public.diavgeia_procurement dp
                       WHERE dp.diavgeia_id = d.id) AS linked_to_contract
        FROM public.diavgeia d ORDER BY d.id
    ''')
    evidence = load_contract_evidence(cur)
    for row in rows:
        row['cites_known_contract'] = evidence.links(row['ada'], row['subject'], stored_pdf_references(row))
        row['removal_reason'] = removal_reason(row)
        del row['pdf_link_scan']
    return [row for row in rows if row['removal_reason']]


def stored_pdf_references(row: dict) -> list[str] | None:
    scan = row.get('pdf_link_scan')
    if not scan:
        return None
    return [ref['reference'] for ref in scan.get('references') or []]


def keep_contract_references(decisions: list[dict], path=CANDIDATE_REFS_CSV) -> int:
    """Store the PDF scans of removed decisions for the importer's contract check."""
    cache = read_candidate_refs(path)
    kept = 0
    for row in decisions:
        refs = stored_pdf_references(row)
        if refs is None or cache.get(row['ada'], {}).get('status') == 'read':
            continue
        cache[row['ada']] = scan_entry(refs, str(row['pdf_link_scan'].get('checked_at') or ''))
        kept += 1
    write_candidate_refs(cache, path)
    return kept


def selected_records(cur) -> tuple[list[dict], list[dict]]:
    ids = [row['id'] for row in candidate_decisions(cur)]
    return [], read_rows(cur, 'SELECT * FROM public.diavgeia WHERE id = ANY(%s) ORDER BY id', (ids,))


def make_manifest(captured: dict) -> dict:
    return {
        'rule_sha256': digest({path: (ROOT / path).read_text() for path in RULE_FILES}),
        'data_sha256': digest(captured),
        'diavgeia_ids': [row['id'] for row in captured['rows']['diavgeia']],
        'affected_rows': {name: len(rows) for name, rows in captured['rows'].items()},
    }


def write_review_csv(path: Path, decisions: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8', newline='') as handle:
        writer = csv.writer(handle)
        writer.writerow(['id', 'ada', 'decision_type', 'org_name_clean', 'subject', 'removal_reason'])
        for row in decisions:
            writer.writerow([row['id'], row['ada'], row['diavgeia_document_type_decision_uid'],
                             row['org_name_clean'], row['subject'], row['removal_reason']])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--preview-dir', type=Path, required=True)
    parser.add_argument('--backup-dir', type=Path)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    if args.apply and not args.backup_dir:
        parser.error('--apply requires --backup-dir')
    conn = psycopg2.connect(load_database_url(None), connect_timeout=15)
    conn.set_session(readonly=not args.apply, isolation_level='REPEATABLE READ')
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SET LOCAL statement_timeout = '300s'")
            if args.apply:
                cur.execute('''LOCK TABLE public.diavgeia, public.payment, public.diavgeia_beneficiary,
                    public.diavgeia_procurement, public.organization IN SHARE ROW EXCLUSIVE MODE''')
            if not args.apply:
                candidates = candidate_decisions(cur)
                before = capture(cur, lambda c: ([], read_rows(
                    c, 'SELECT * FROM public.diavgeia WHERE id = ANY(%s) ORDER BY id',
                    ([row['id'] for row in candidates],))))
                manifest = make_manifest(before)
                write_json(args.preview_dir / 'preview.json', manifest)
                write_review_csv(args.preview_dir / 'removal-list.csv', candidates)
                conn.rollback()
                reasons = {}
                for row in candidates:
                    reasons[row['removal_reason']] = reasons.get(row['removal_reason'], 0) + 1
                print(serialized({'affected_rows': manifest['affected_rows'], 'reasons': reasons,
                                  'preview': str(args.preview_dir / 'preview.json')}))
                return
            before = capture(cur, selected_records)
            manifest = make_manifest(before)
            if manifest != json.loads((args.preview_dir / 'preview.json').read_text()):
                raise RuntimeError('Selection or dependencies changed since the preview; no deletion performed.')
            write_json(args.backup_dir / 'backup.json', before)
            write_json(args.backup_dir / 'manifest.json', manifest)
            backup = json.loads((args.backup_dir / 'backup.json').read_text())
            if digest(backup) != digest(json.loads(serialized(before))):
                raise RuntimeError('Backup read-back verification failed; no deletion performed.')
            kept_scans = keep_contract_references(before['rows']['diavgeia'])
            dids = manifest['diavgeia_ids']
            cur.execute('UPDATE public.organization SET diavgeia_id = NULL WHERE diavgeia_id = ANY(%s)', (dids,))
            detached_orgs = cur.rowcount
            cur.execute('UPDATE public.payment SET diavgeia_id = NULL WHERE diavgeia_id = ANY(%s)', (dids,))
            detached_payments = cur.rowcount
            cur.execute('DELETE FROM public.diavgeia WHERE id = ANY(%s) RETURNING id', (dids,))
            deleted_ids = sorted(row['id'] for row in cur.fetchall())
            if deleted_ids != dids:
                raise RuntimeError('Deleted IDs differ from the preview.')
            cur.execute('SET CONSTRAINTS ALL IMMEDIATE')
            after = capture(cur, selected_records)
            if after['rows']['diavgeia']:
                raise RuntimeError('Selected decisions remain; rolling back.')
            deleted = {t: before['counts_before'][t] - after['counts_before'][t] for t in before['rows']}
            expected = {t: len(rows) for t, rows in before['rows'].items()}
            expected.update(payment=0, organization=0)
            if deleted != expected:
                raise RuntimeError('Unexpected table changes: ' + serialized(deleted))
            result = {'applied_at': datetime.now(timezone.utc), 'deleted': deleted,
                      'detached_organization_references': detached_orgs,
                      'detached_payment_references': detached_payments,
                      'kept_pdf_contract_scans': kept_scans,
                      'backup': str(args.backup_dir / 'backup.json')}
            conn.commit()
            write_json(args.backup_dir / 'result.json', result)
            print(serialized(result))
    finally:
        conn.rollback()
        conn.close()


if __name__ == '__main__':
    main()
