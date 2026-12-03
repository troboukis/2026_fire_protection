"""Read-only screening of repeated direct awards to the same contractor.

Run with the project Python from the repository root. Values are contract values
without VAT, using the yearly report's first contract-amount row, not payments
made. Cancelled and superseded contracts are removed before the year/amount
filters. Optional document-review decisions are explicit, fingerprinted inputs;
no database values are changed. All qualifying groups are exported, not a sample.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal
import hashlib
import html
import importlib.util
from itertools import combinations
import json
from pathlib import Path
import re
import shlex
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
TZ = ZoneInfo('Europe/Athens')
spec = importlib.util.spec_from_file_location('yearly_builder', ROOT / 'scripts/reports/yearly-report-2026/build_yearly_report.py')
builder = importlib.util.module_from_spec(spec)
spec.loader.exec_module(builder)


def encoded(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(type(value).__name__)


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=encoded) + '\n')


def load_database():
    connection = psycopg2.connect(dotenv_values(ROOT / '.env')['DATABASE_URL'], connect_timeout=20,
                                  application_name='firewatch_splitting_readonly')
    try:
        connection.set_session(isolation_level='REPEATABLE READ', readonly=True)
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("SET LOCAL statement_timeout = '90s'")
            cursor.execute("SELECT now() AS snapshot_at, current_setting('transaction_read_only') AS read_only, (now() AT TIME ZONE 'Europe/Athens')::date AS snapshot_date")
            meta = dict(cursor.fetchone())
            assert meta['read_only'] == 'on'
            params = {'snap': meta['snapshot_at'].isoformat()}
            extra = ('p.organization_vat_number, p.submission_at, p.updated_at, p.auction_ref_no, '
                     'p.notice_reference_number, p.budget, p.contract_budget, p.next_modified, '
                     'p.next_extended, p.cancellation_date, p.cancellation_type, p.cancellation_reason, '
                     'p.units_operator, p.organization_key, p.municipality_key')
            query = builder.SQL['procurement'].replace('p.organization_key, p.municipality_key', extra)
            data = {'meta': meta}
            for key in ('procurement', 'organization', 'municipality', 'region', 'cpv'):
                cursor.execute(query if key == 'procurement' else builder.SQL[key], params)
                data[key] = [dict(row) for row in cursor.fetchall()]
            cursor.execute('SELECT procurement_id, id, amount_without_vat, amount_with_vat, beneficiary_vat_number, beneficiary_name FROM public.payment WHERE created_at <= %s AND procurement_id IS NOT NULL ORDER BY procurement_id,id', (params['snap'],))
            data['contract_amounts'] = [dict(row) for row in cursor.fetchall()]
        connection.rollback()
        return data
    finally:
        connection.close()


def hydrated(data):
    for row in data['procurement']:
        for field in ('contract_signed_date', 'start_date', 'end_date', 'cancellation_date'):
            if isinstance(row.get(field), str):
                row[field] = date.fromisoformat(row[field])
        for field in ('amount_without_vat', 'amount_with_vat', 'budget', 'contract_budget'):
            if row.get(field) is not None:
                row[field] = Decimal(str(row[field]))
    return data


def vat(value):
    value = re.sub(r'[\s.\-]', '', (value or '').strip()).removeprefix('EL')
    return value if re.fullmatch(r'\d{9}', value, re.ASCII) else None


def state_reason(row, successors):
    if row['cancelled'] is True:
        return 'Ακυρωμένη'
    if row['cancelled'] is not False:
        return 'Χωρίς σαφή κατάσταση ακύρωσης'
    if builder.btrim(row['next_ref_no']):
        return 'Έχει επόμενο ΑΔΑΜ: ' + row['next_ref_no']
    if row['reference_number'] in successors:
        return 'Νεότερη εγγραφή την αναφέρει ως προηγούμενη έκδοση'
    return None


def apply_reviews(eligible, reviews, all_rows):
    """Use explicit document findings only while their source fields still match."""
    by_ref = {r['reference_number']: r for r in all_rows}
    eligible_refs = {r['reference_number'] for r in eligible}
    dropped, applied = {}, []
    for decision in reviews:
        earlier, later = decision['earlier'], decision['later']
        if earlier not in eligible_refs or later not in eligible_refs:
            continue
        for reference in (earlier, later):
            for field, expected in decision['expected'][reference].items():
                actual = by_ref[reference][field]
                if json.loads(json.dumps(actual, default=encoded)) != expected:
                    raise ValueError(f'Η τεκμηρίωση επανάρτησης χρειάζεται επανέλεγχο: {reference}, {field}')
            pdf = ROOT / decision['documents'][reference]['path']
            if hashlib.sha256(pdf.read_bytes()).hexdigest() != decision['documents'][reference]['sha256']:
                raise ValueError(f'Άλλαξε το τεκμήριο επανάρτησης: {reference}')
        if earlier in dropped:
            raise ValueError(f'Διπλή απόφαση αποκλεισμού: {earlier}')
        dropped[earlier] = decision['reason']
        applied.append(decision)
    return [r for r in eligible if r['reference_number'] not in dropped], applied


def analyse(data, year, minimum, maximum, reviews, previous, annotations=(), identities=()):
    rows = data['procurement']
    end = min(date.fromisoformat(str(data['meta']['snapshot_date'])), date(year, 12, 31))
    start = date(year, 1, 1)
    if end < start:
        raise ValueError('Το έτος ελέγχου είναι μεταγενέστερο του στιγμιότυπου')
    successors = {builder.btrim(r['prev_reference_no']) for r in rows if builder.btrim(r['prev_reference_no'])}
    # Inspect the complete database before restricting dates: a later-year or
    # cancelled successor must not make its predecessor reappear as current.
    canonical = builder.dedupe_contracts(rows)
    scoped = [r for r in canonical if start <= (r['contract_signed_date'] or date.min) <= end
              and r['reference_number'] not in builder.EXCLUDED_CONTRACT_REFERENCES
              and state_reason(r, successors) is None]
    direct = [r for r in scoped if builder.procedure_label(r['procedure_type_value']) == 'Απευθείας Ανάθεση']
    eligible = [r for r in direct if r['amount_without_vat'] is not None
                and minimum <= r['amount_without_vat'] <= maximum]
    references = [r['reference_number'] for r in eligible]
    if None in references or len(set(references)) != len(references):
        raise ValueError('Απουσία ή διπλοεγγραφή ΑΔΑΜ στις επιλεγμένες συμβάσεις')
    amount_counts = Counter(r['procurement_id'] for r in data['contract_amounts'])
    if any(amount_counts[r['id']] != 1 for r in eligible):
        raise ValueError('Δεν υπάρχει ακριβώς μία εγγραφή αξίας ανά επιλεγμένη σύμβαση')
    orgs = {r['organization_key']: r for r in data['organization']}
    munis = {r['municipality_key']: r for r in data['municipality']}
    regions = {r['region_key']: r for r in data['region']}
    cpvs = defaultdict(set)
    for cpv in data['cpv']:
        cpvs[cpv['procurement_id']].add(cpv['cpv_key'])
    for row in eligible:
        source_org = orgs.get(row['organization_key'], {})
        authority_vat = vat(row['organization_vat_number'])
        authority_identity = ('vat:' + authority_vat) if authority_vat else (
            'organization:' + row['organization_key'] if row['organization_key'] else None)
        if not authority_identity and row['canonical_owner_scope'] in ('municipality', 'region'):
            key = row.get(row['canonical_owner_scope'] + '_key')
            authority_identity = row['canonical_owner_scope'] + ':' + key if key else None
        row.update(authority_identity=authority_identity,
                   authority_label=builder.authority_label(row, orgs, munis, regions),
                   authority_source_name=source_org.get('organization_value'),
                   contractor_vat_normalized=vat(row['beneficiary_vat_number']),
                   cpv_codes=sorted(cpvs[row['id']]),
                   source_url='https://cerpp.eprocurement.gov.gr/khmdhs-opendata/contract/attachment/' + row['reference_number'])
    verified_identities = []
    eligible_by_ref = {r['reference_number']: r for r in eligible}
    for identity in identities:
        row = eligible_by_ref.get(identity['reference'])
        if row is None:
            continue
        for field, expected in identity['expected'].items():
            if json.loads(json.dumps(row[field], default=encoded)) != expected:
                raise ValueError('Άλλαξαν τα στοιχεία που καλύπτει η διασταύρωση ΑΦΜ')
        document = identity['document']
        if hashlib.sha256((ROOT / document['path']).read_bytes()).hexdigest() != document['sha256']:
            raise ValueError('Άλλαξε το τεκμήριο της διασταύρωσης ΑΦΜ')
        verified_vat = vat(identity['contractor_vat'])
        if verified_vat is None:
            raise ValueError('Η διασταύρωση δεν δίνει σαφές ΑΦΜ εννέα ψηφίων')
        row['contractor_vat_normalized'] = verified_vat
        row['contractor_identity_source'] = identity
        verified_identities.append(identity)
    screened, applied_reviews = apply_reviews(eligible, reviews, rows)
    grouped = defaultdict(list)
    missing_identity = []
    for row in screened:
        if not row['authority_identity'] or not row['contractor_vat_normalized']:
            missing_identity.append(row)
        else:
            grouped[(row['authority_identity'], row['contractor_vat_normalized'])].append(row)
    groups = []
    for (authority, contractor), contracts in grouped.items():
        if len(contracts) < 2:
            continue
        contracts.sort(key=lambda r: (r['contract_signed_date'], r['reference_number']))
        pairs = []
        for first, second in combinations(contracts, 2):
            pairs.append({'first': first['reference_number'], 'second': second['reference_number'],
                          'gap_days': (second['contract_signed_date'] - first['contract_signed_date']).days,
                          'common_cpvs': sorted(set(first['cpv_codes']) & set(second['cpv_codes'])),
                          'same_award_reference': bool(first['auction_ref_no']) and first['auction_ref_no'] == second['auction_ref_no'],
                          'same_contract_number': bool(first['contract_number']) and first['contract_number'] == second['contract_number']})
        groups.append({'authority_identity': authority, 'contractor_vat': contractor,
                       'authority_labels': sorted({r['authority_label'] for r in contracts}),
                       'authority_source_names': sorted({r['authority_source_name'] for r in contracts if r['authority_source_name']}),
                       'contractor_names': sorted({r['beneficiary_name'] for r in contracts if r['beneficiary_name']}),
                       'count': len(contracts), 'total_without_vat': sum((r['amount_without_vat'] for r in contracts), Decimal(0)),
                       'first_signed': contracts[0]['contract_signed_date'], 'last_signed': contracts[-1]['contract_signed_date'],
                       'min_gap_days': min(p['gap_days'] for p in pairs),
                       'same_day_pairs': sum(p['gap_days'] == 0 for p in pairs),
                       'same_day_common_cpv_pairs': sum(p['gap_days'] == 0 and bool(p['common_cpvs']) for p in pairs),
                       'pairs': pairs, 'rows': contracts})
    for group in groups:
        group['authority_display'] = ' / '.join(group['authority_labels'])
        group['contractor_display'] = group['contractor_names'][0] if group['contractor_names'] else group['contractor_vat']
        refs = {r['reference_number'] for r in group['rows']}
        for annotation in annotations:
            if (annotation['authority_identity'], annotation['contractor_vat']) != (group['authority_identity'], group['contractor_vat']):
                continue
            if set(annotation['references']) != refs:
                raise ValueError('Άλλαξαν οι συμβάσεις που καλύπτει η σημείωση της περίπτωσης')
            for row in group['rows']:
                for field, expected in annotation.get('expected', {}).get(row['reference_number'], {}).items():
                    if json.loads(json.dumps(row[field], default=encoded)) != expected:
                        raise ValueError('Άλλαξαν τα στοιχεία που καλύπτει η σημείωση της περίπτωσης')
            for source in annotation.get('documents', []):
                if hashlib.sha256((ROOT / source['path']).read_bytes()).hexdigest() != source['sha256']:
                    raise ValueError('Άλλαξε το τεκμήριο της ονομασίας φορέα/αναδόχου')
            for field in ('authority_display', 'contractor_display', 'note'):
                if field in annotation:
                    group[field] = annotation[field]
    groups.sort(key=lambda g: (-g['same_day_common_cpv_pairs'], g['min_gap_days'], -g['count'], -g['total_without_vat'], g['authority_identity'], g['contractor_vat']))
    for i, group in enumerate(groups, 1):
        group['group_id'] = i
    all_current = {r['reference_number']: r for r in rows}
    removed = []
    final_refs = {r['reference_number'] for g in groups for r in g['rows']}
    reviewed_drops = {r['earlier']: r['reason'] for r in applied_reviews}
    old_refs = {r['reference_number'] for g in previous.get('groups', []) for r in g['rows']}
    for reference in sorted(old_refs - final_refs):
        row = all_current.get(reference)
        reason = 'Δεν υπάρχει στο νέο στιγμιότυπο' if row is None else (
            state_reason(row, successors) or reviewed_drops.get(reference) or 'Δεν σχηματίζει πλέον ομάδα τουλάχιστον δύο συμβάσεων μετά τους αποκλεισμούς')
        removed.append({'reference': reference, 'reason': reason, 'current': row})
    contracts = [r for group in groups for r in group['rows']]
    assert len({r['reference_number'] for r in contracts}) == len(contracts)
    assert all(state_reason(r, successors) is None for r in contracts)
    assert all(len({r['authority_identity'] for r in g['rows']}) == 1 and
               len({r['contractor_vat_normalized'] for r in g['rows']}) == 1 for g in groups)
    return {'meta': data['meta'], 'criteria': {'year': year, 'start': start, 'end': end,
             'minimum_without_vat': minimum, 'maximum_without_vat': maximum, 'inclusive': True,
             'minimum_contracts': 2, 'grouping': 'same authority VAT (organization identifier fallback), same single contractor VAT',
             'amount_basis': 'Contract value without VAT from the yearly report contract-amount row; not disbursed payments',
             'version_filter': 'All stored records before date and amount filters, both directions; no cancelled contracts'},
            'counts': {'loaded': len(rows), 'current_in_year': len(scoped), 'direct_in_year': len(direct),
                       'in_amount_band': len(eligible), 'reviewed_postings_removed': len(applied_reviews),
                       'source_verified_identities': len(verified_identities),
                       'missing_identity': len(missing_identity), 'qualifying_groups': len(groups),
                       'grouped_contracts': len(contracts), 'same_day_groups': sum(g['same_day_pairs'] > 0 for g in groups)},
            'groups': groups, 'document_review_decisions': applied_reviews,
            'identity_review_decisions': verified_identities,
            'missing_identity': missing_identity, 'changes_from_previous_raw_results': removed,
            'all_in_amount_band': eligible}


def apply_case_reviews(data, review):
    """Apply explicit case decisions after screening, preserving original IDs."""
    if not review:
        return data
    if review['year'] != data['criteria']['year'] or data.get('case_reviews_applied'):
        raise ValueError('Ο έλεγχος περιπτώσεων δεν αντιστοιχεί στο έτος ή έχει ήδη εφαρμοστεί')
    data = deepcopy(data)
    data['automatic_screen_counts'] = dict(data['counts'])
    data['automatic_groups'] = deepcopy(data['groups'])
    catalogue = {(r['authority_identity'], r['contractor_vat']): r for r in review['catalogue']}
    by_id = {}
    for group in data['groups']:
        original = catalogue.get((group['authority_identity'], group['contractor_vat']))
        if original is None:
            raise ValueError('Νέα περίπτωση χωρίς σταθερό αριθμό· απαιτείται επέκταση καταλόγου')
        if set(original['references']) != {r['reference_number'] for r in group['rows']}:
            raise ValueError('Άλλαξαν οι συμβάσεις της αξιολογημένης περίπτωσης')
        group['group_id'] = original['group_id']
        group['review_status'] = 'unreviewed'
        by_id[group['group_id']] = group
    exclusions, applied, corrections = [], [], []
    for decision in review['decisions']:
        group = by_id.get(decision['group_id'])
        if group is None:
            continue
        current = {r['reference_number'] for r in group['rows']}
        if current != set(decision['expected_references']):
            raise ValueError('Η απόφαση περίπτωσης αφορά διαφορετικά ΑΔΑΜ από τα τρέχοντα')
        retained = set(decision.get('retained_references', []))
        if decision['action'] not in ('retain', 'exclude', 'pending') or not retained <= current:
            raise ValueError('Μη έγκυρη απόφαση περίπτωσης')
        if decision['action'] in ('retain', 'pending') and len(retained) < 2:
            raise ValueError('Η διατηρούμενη περίπτωση πρέπει να περιέχει τουλάχιστον δύο συμβάσεις')
        if group.get('user_retained') and not set(group['user_retained']) <= retained:
            raise ValueError('Η απόφαση αναιρεί συμβάσεις που κράτησε ρητά ο χρήστης')
        for document in decision.get('documents', []):
            if hashlib.sha256((ROOT / document['path']).read_bytes()).hexdigest() != document['sha256']:
                raise ValueError('Άλλαξε συμφωνητικό στο οποίο βασίστηκε η αξιολόγηση')
        for correction in decision.get('field_corrections', []):
            if correction['field'] != 'amount_without_vat' or correction['reference'] not in current:
                raise ValueError('Μη επιτρεπτή διόρθωση από συμφωνητικό')
            evidence = next((d for d in decision.get('documents', []) if d['reference'] == correction['reference']), None)
            if evidence is None or correction['source_page'] not in evidence['pages']:
                raise ValueError('Η διόρθωση αξίας δεν συνδέεται με ελεγμένη σελίδα συμφωνητικού')
            row = next(r for r in group['rows'] if r['reference_number'] == correction['reference'])
            if Decimal(str(row['amount_without_vat'])) != Decimal(correction['before']):
                raise ValueError('Άλλαξε η αξία που καλύπτει η διόρθωση από συμφωνητικό')
            corrected = Decimal(correction['after'])
            if not Decimal(str(data['criteria']['minimum_without_vat'])) <= corrected <= Decimal(str(data['criteria']['maximum_without_vat'])):
                raise ValueError('Η επιβεβαιωμένη αξία είναι εκτός των ορίων της έρευνας')
            row['database_amount_without_vat'] = row['amount_without_vat']
            row['amount_without_vat'] = corrected
            corrections.append(correction)
        for row in group['rows']:
            if row['reference_number'] not in retained:
                exclusions.append({'group_id': group['group_id'], 'reference': row['reference_number'],
                                   'reviewer': decision['reviewer'],
                                   'reason': decision.get('excluded_reasons', {}).get(row['reference_number'], decision['reason']), 'row': row})
        applied.append(decision)
        if decision['action'] == 'exclude':
            del by_id[group['group_id']]
            continue
        if decision['reviewer'] == 'user':
            group['user_retained'] = sorted(retained)
        group['rows'] = [r for r in group['rows'] if r['reference_number'] in retained]
        group['count'] = len(group['rows'])
        group['total_without_vat'] = sum((Decimal(str(r['amount_without_vat'])) for r in group['rows']), Decimal(0))
        group['first_signed'] = group['rows'][0]['contract_signed_date']
        group['last_signed'] = group['rows'][-1]['contract_signed_date']
        group['pairs'] = [p for p in group['pairs'] if p['first'] in retained and p['second'] in retained]
        group['min_gap_days'] = min(p['gap_days'] for p in group['pairs'])
        group['same_day_pairs'] = sum(p['gap_days'] == 0 for p in group['pairs'])
        group['same_day_common_cpv_pairs'] = sum(p['gap_days'] == 0 and bool(p['common_cpvs']) for p in group['pairs'])
        group['review_status'] = 'pending' if decision['action'] == 'pending' else decision['reviewer'] + '_retained'
        group['note'] = decision.get('note', decision['reason'])
        group['case_review'] = decision
        if decision.get('subcases'):
            all_refs = [ref for subcase in decision['subcases'] for ref in subcase['references']]
            if set(all_refs) != retained or len(all_refs) != len(retained):
                raise ValueError('Τα επιμέρους αντικείμενα δεν διαχωρίζουν σωστά τις συμβάσεις')
            group['subcases'] = [{**s, 'total_without_vat': sum((Decimal(str(r['amount_without_vat']))
                                  for r in group['rows'] if r['reference_number'] in s['references']), Decimal(0))}
                                 for s in decision['subcases']]
    data['groups'] = sorted((g for g in by_id.values() if g['review_status'] != 'pending'), key=lambda g: g['group_id'])
    data['pending_groups'] = sorted((g for g in by_id.values() if g['review_status'] == 'pending'), key=lambda g: g['group_id'])
    data['case_review_exclusions'] = exclusions
    data['case_reviews_applied'] = applied
    data['document_value_corrections'] = corrections
    document_reviews = [d for d in applied if d.get('document_reviewer', d['reviewer']) == 'assistant']
    examined = {document['reference'] for decision in document_reviews
                for document in decision.get('documents', [])}
    data['counts'].update(qualifying_groups=len(data['groups']),
                          grouped_contracts=sum(g['count'] for g in data['groups']),
                          same_day_groups=sum(g['same_day_pairs'] > 0 for g in data['groups']),
                          reviewed_groups=sum(g['review_status'] != 'unreviewed' for g in data['groups']),
                          unreviewed_groups=sum(g['review_status'] == 'unreviewed' for g in data['groups']),
                          pending_groups=len(data['pending_groups']),
                          pending_contracts=sum(g['count'] for g in data['pending_groups']),
                          object_reviewed_contracts=len(examined),
                          object_reviewed_cases=len({d['group_id'] for d in document_reviews}))
    return data


def euros(value):
    return f'{Decimal(value):,.2f}'.replace(',', '\0').replace('.', ',').replace('\0', '.') + ' €'


def cell(value):
    return str(value or '—').replace('|', '\\|').replace('\n', ' ')


def grouped_exclusions(data, reviewer):
    """Restore case context for exclusions, keeping each reviewer's choices separate."""
    originals = {row['reference_number']: group for group in data.get('automatic_groups', [])
                 for row in group['rows']}
    remaining = {g['group_id']: g for g in [*data['groups'], *data.get('pending_groups', [])]}
    documents = {(decision['group_id'], document['reference']): document
                 for decision in data.get('case_reviews_applied', []) if decision['reviewer'] == reviewer
                 for document in decision.get('documents', [])}
    cases = {}
    for exclusion in data.get('case_review_exclusions', []):
        if exclusion['reviewer'] != reviewer:
            continue
        gid, reference = exclusion['group_id'], exclusion['reference']
        original = originals.get(reference)
        if original is None:
            raise ValueError('Λείπουν τα στοιχεία φορέα–αναδόχου αποκλεισμένης σύμβασης')
        case = cases.setdefault(gid, {
            'group_id': gid, 'authority_display': original['authority_display'],
            'contractor_display': original['contractor_display'], 'contractor_vat': original['contractor_vat'],
            'original_count': len(original['rows']), 'exclusions': [], 'remaining': remaining.get(gid),
        })
        case['exclusions'].append({**exclusion, 'document': documents.get((gid, reference))})
    for case in cases.values():
        case['exclusions'].sort(key=lambda e: (str(e['row']['contract_signed_date'] or ''), e['reference']))
        case['reasons'] = list(dict.fromkeys(e['reason'] for e in case['exclusions']))
        case['whole_case'] = len(case['exclusions']) == case['original_count']
    return [cases[gid] for gid in sorted(cases)]


def markdown(data, command):
    counts = data['counts']
    text = [f'# Έλεγχος πιθανών κατατμήσεων — {data["criteria"]["year"]}', '',
            f'Στιγμιότυπο βάσης: {data["meta"]["snapshot_at"]}. Μόνο ανάγνωση.', '',
            f'**{counts["qualifying_groups"]} συνδυασμοί φορέα–αναδόχου, με {counts["grouped_contracts"]} συμβάσεις συνολικά.**', '',
            'Κάθε περίπτωση περιλαμβάνει τουλάχιστον δύο απευθείας αναθέσεις στον ίδιο φορέα και στον ίδιο ΑΦΜ αναδόχου, καθεμία 20.000–40.000 € χωρίς ΦΠΑ (περιλαμβάνονται τα όρια). Περίοδος: ' + str(data['criteria']['start']) + ' έως ' + str(data['criteria']['end']) + '.', '',
            'Ακυρωμένες και παλαιότερες εκδόσεις εξαιρούνται πριν από τα φίλτρα ημερομηνίας/ποσού. Τα ποσά είναι αξίες συμβάσεων, όχι πληρωμές. Η κατάταξη χρησιμοποιεί κοινά CPV την ίδια ημέρα και χρονική απόσταση, χωρίς βαθμολογία πιθανότητας. Οι περιπτώσεις προκύπτουν από τις συλλεγμένες συμβάσεις και δεν αποτελούν διαπίστωση παράβασης.', '',
            f'{counts["source_verified_identities"]} ΑΦΜ διασταυρώθηκαν στα συμφωνητικά για την ανάλυση, με διατήρηση των αρχικών στοιχείων της βάσης. {counts["missing_identity"]} εγγραφές δεν ομαδοποιήθηκαν επειδή δεν τεκμηριώνεται σαφές ΑΦΜ εννέα ψηφίων.', '',
            '| # | Φορέας | Ανάδοχος | ΑΦΜ | Συμβάσεις | Σύνολο χωρίς ΦΠΑ | Ελάχιστη απόσταση ημερών |',
            '|---|---|---|---|---:|---:|---:|']
    for g in data['groups']:
        text.append(f'| {g["group_id"]} | {cell(g["authority_display"])} | {cell(g["contractor_display"])} | {g["contractor_vat"]} | {g["count"]} | {euros(g["total_without_vat"])} | {g["min_gap_days"]} |')
    for g in data['groups']:
        text += ['', f'## {g["group_id"]}. {g["authority_display"]}', '',
                 f'Ανάδοχος: {g["contractor_display"]} · ΑΦΜ {g["contractor_vat"]}.', '',
                 g.get('note', 'Επαναλαμβανόμενες αναθέσεις στον ίδιο ανάδοχο. Τα παρακάτω στοιχεία προέρχονται από τη βάση.'), '',
                 '| ΑΔΑΜ / συμφωνητικό | Υπογραφή | Αξία χωρίς ΦΠΑ | Περιγραφή πηγής | CPV | Απόφαση ανάθεσης | Αρ. σύμβασης | Υπηρεσιακή μονάδα |',
                 '|---|---|---:|---|---|---|---|---|']
        for r in g['rows']:
            text.append(f'| [{r["reference_number"]}]({r["source_url"]}) | {r["contract_signed_date"]} | {euros(r["amount_without_vat"])} | {cell(r.get("short_descriptions") or r["title"])} | {cell(", ".join(r["cpv_codes"]))} | {cell(r["auction_ref_no"])} | {cell(r["contract_number"])} | {cell(r["units_operator"])} |')
        for subcase in g.get('subcases', []):
            text += ['', f'- {subcase["label"]}: {", ".join(subcase["references"])} · {euros(subcase["total_without_vat"])} χωρίς ΦΠΑ.']
        documents = g.get('case_review', {}).get('documents', [])
        retained = {r['reference_number'] for r in g['rows']}
        if documents:
            text += ['', 'Τεκμηρίωση αντικειμένου: ' + '; '.join(d['reference'] + ', σελ. ' + ', '.join(map(str, d['pages'])) for d in documents if d['reference'] in retained) + '.']
    if data.get('pending_groups'):
        text += ['', '## Προς τεχνική διασταύρωση — εκτός κύριας λίστας', '']
        for g in data['pending_groups']:
            text += [f'### Αρχική περίπτωση {g["group_id"]}: {g["authority_display"]} / {g["contractor_display"]}', '', g['note'], '']
            for r in g['rows']:
                text.append(f'- [{r["reference_number"]}]({r["source_url"]}): {euros(r["amount_without_vat"])} χωρίς ΦΠΑ.')
    if data.get('document_value_corrections'):
        text += ['', '## Διαφορές ποσού από συμφωνητικό', '']
        for r in data['document_value_corrections']:
            text.append(f'- {r["reference"]}, σελ. {r["source_page"]}: {r["reason"]} Η αρχική τιμή διατηρείται στο database_amount_without_vat και η διόρθωση εφαρμόζεται μόνο στην έρευνα.')
    for reviewer, heading in [('assistant', 'Αποκλεισμοί που αποφάσισα εγώ'), ('user', 'Αποκλεισμοί που ζήτησες εσύ')]:
        cases = grouped_exclusions(data, reviewer)
        if not cases:
            continue
        text += ['', f'## {heading}', '',
                 f'{sum(len(c["exclusions"]) for c in cases)} συμβάσεις από {len(cases)} αρχικές περιπτώσεις.', '']
        for case in cases:
            scope = 'Ολόκληρη η περίπτωση' if case['whole_case'] else 'Μέρος της περίπτωσης'
            text += [f'### {case["group_id"]}. {case["authority_display"]} → {case["contractor_display"]}', '',
                     f'{scope} · ΑΦΜ αναδόχου: {case["contractor_vat"]}.', '']
            if len(case['reasons']) == 1:
                text += [case['reasons'][0], '']
            if case['remaining']:
                text += ['Παρέμειναν στην έρευνα: ' + ', '.join(r['reference_number'] for r in case['remaining']['rows']) + '.', '']
            text += ['| ΑΔΑΜ / συμφωνητικό | Υπογραφή | Αξία χωρίς ΦΠΑ | Πρωτότυπος τίτλος | Περιγραφή πηγής | Υπηρεσιακή μονάδα | Λόγος αποκλεισμού | Σελίδες τεκμηρίωσης |',
                     '|---|---|---:|---|---|---|---|---|']
            for exclusion in case['exclusions']:
                row = exclusion['row']
                pages = ', '.join(map(str, (exclusion['document'] or {}).get('pages', []))) or '—'
                reason = cell(exclusion['reason']) if len(case['reasons']) > 1 else 'Βλ. αιτιολογία περίπτωσης.'
                text.append(f'| [{exclusion["reference"]}]({row["source_url"]}) | {row["contract_signed_date"]} | {euros(row["amount_without_vat"])} | {cell(row["title"])} | {cell(row.get("short_descriptions"))} | {cell(row["units_operator"])} | {reason} | {pages} |')
    text += ['', '## Διασταύρωση ΑΦΜ στα συμφωνητικά', '', '| ΑΔΑΜ | ΑΦΜ στη βάση | ΑΦΜ στο συμφωνητικό |', '|---|---|---|']
    for r in data['identity_review_decisions']:
        text.append(f'| {r["reference"]} | {cell(r["expected"]["beneficiary_vat_number"])} | {r["contractor_vat"]} |')
    text += ['', '## Εγγραφές χωρίς τεκμηριωμένο ΑΦΜ', '', '| ΑΔΑΜ | Ανάδοχος στη βάση | ΑΦΜ στη βάση |', '|---|---|---|']
    for r in data['missing_identity']:
        text.append(f'| {r["reference_number"]} | {cell(r["beneficiary_name"])} | {cell(r["beneficiary_vat_number"])} |')
    text += ['', '## Επανεξέταση αναρτήσεων με κοινή διαδικασία', '']
    for r in data['document_review_decisions']:
        text += [f'- {r["earlier"]} / {r["later"]}: {r["reason"]}', '']
    text += ['## Εγγραφές της προηγούμενης λίστας που δεν προσμετρώνται πλέον', '', '| ΑΔΑΜ | Αιτία |', '|---|---|']
    for r in data['changes_from_previous_raw_results']:
        text.append(f'| {r["reference"]} | {cell(r["reason"])} |')
    text += ['', '## Αναπαραγωγή', '', '```bash', command, '```', '']
    return '\n'.join(text)


def html_report(data):
    """Keep the original standalone report layout, populated from final results."""
    counts, criteria = data['counts'], data['criteria']
    if counts['qualifying_groups'] != len(data['groups']) or counts['grouped_contracts'] != sum(len(g['rows']) for g in data['groups']):
        raise ValueError('Οι μετρήσεις δεν συμφωνούν με τις αναλυτικές εγγραφές')

    def esc(value):
        return html.escape('' if value is None else str(value), quote=True)

    def day(value):
        return date.fromisoformat(str(value)[:10]).strftime('%d/%m/%Y') if value else '—'

    def source(reference):
        if not reference:
            return '—'
        if not re.fullmatch(r'\d{2}SYMV\d{9}', reference, re.ASCII):
            raise ValueError('Μη έγκυρο ΑΔΑΜ στην αναφορά')
        url = 'https://cerpp.eprocurement.gov.gr/khmdhs-opendata/contract/attachment/' + reference
        return f'<a href="{url}">{esc(reference)}</a>'

    def exclusions_report(reviewer, heading):
        cases = grouped_exclusions(data, reviewer)
        if not cases:
            return ''
        navigation, blocks = [], []
        for case in cases:
            gid = case['group_id']
            anchor = f'excluded-{reviewer}-{gid}'
            search_text = ' '.join([case['authority_display'], case['contractor_display'], case['contractor_vat'],
                                    *case['reasons'], *[str(e['row'].get(field) or '') for e in case['exclusions']
                                    for field in ('reference_number', 'title', 'short_descriptions', 'units_operator')]])
            attrs = f'data-exclusion-case="{gid}" data-reviewer="{reviewer}" data-search="{esc(search_text)}"'
            scope = 'Ολόκληρη η περίπτωση' if case['whole_case'] else 'Μέρος της περίπτωσης'
            navigation.append(f'<tr {attrs}><td><a href="#{anchor}">{gid}</a></td><td>{esc(case["authority_display"])}</td><td>{esc(case["contractor_display"])}</td><td>{len(case["exclusions"])}</td><td>{scope}</td></tr>')
            common_reason = len(case['reasons']) == 1
            reason = f'<p><strong>Λόγος αποκλεισμού:</strong> {esc(case["reasons"][0])}</p>' if common_reason else ''
            remaining = ''
            if case['remaining']:
                kept = case['remaining']
                status = 'προς τεχνική διασταύρωση' if kept.get('review_status') == 'pending' else 'ως ενδείξεις κατάτμησης'
                remaining = f'<p><strong>Παρέμειναν {status}:</strong> {", ".join(source(r["reference_number"]) for r in kept["rows"])}. <a href="#group-{gid}">Δες το σκεπτικό της διατήρησής τους.</a></p>'
            rows = []
            for exclusion in case['exclusions']:
                row = exclusion['row']
                pages = (exclusion['document'] or {}).get('pages', [])
                evidence = f'<br><span class="small">Τεκμηρίωση: σελ. {", ".join(map(str, pages))}</span>' if pages else ''
                row_reason = '' if common_reason else f'<td class="exclusion-reason">{esc(exclusion["reason"])}</td>'
                rows.append(f'<tr data-excluded-reference="{esc(exclusion["reference"])}"><td>{source(exclusion["reference"])}{evidence}</td><td>{day(row["contract_signed_date"])}</td><td class="number">{euros(row["amount_without_vat"])}</td><td>{esc(row["title"])}</td><td>{esc(row.get("short_descriptions"))}</td><td>{esc(", ".join(row["cpv_codes"]))}</td><td>{esc(row["contract_number"])}</td><td>{esc(row["units_operator"])}</td>{row_reason}</tr>')
            reason_header = '' if common_reason else '<th>Λόγος αποκλεισμού</th>'
            blocks.append(f'<section class="group" id="{anchor}" {attrs}><p class="status">{scope} · Αποκλεισμένες συμβάσεις: {len(case["exclusions"])} από {case["original_count"]}</p><h2>{gid}. {esc(case["authority_display"])} → {esc(case["contractor_display"])}</h2><p>ΑΦΜ αναδόχου: <strong>{esc(case["contractor_vat"])}</strong></p>{reason}{remaining}<div class="scroll"><table><thead><tr><th>Σύμβαση / πηγή ΚΗΜΔΗΣ</th><th>Υπογραφή (ΚΗΜΔΗΣ)</th><th>Αξία χωρίς ΦΠΑ</th><th>Πρωτότυπος τίτλος</th><th>Πρωτότυπη περιγραφή</th><th>CPV</th><th>Αρ. σύμβασης</th><th>Υπηρεσιακή μονάδα</th>{reason_header}</tr></thead><tbody>{"".join(rows)}</tbody></table></div></section>')
        count = sum(len(c['exclusions']) for c in cases)
        explanation = 'Παρακάτω φαίνονται μόνο οι δικές μου αποφάσεις, ανά φορέα και ανάδοχο. Σε κάθε αρχική περίπτωση αναγράφονται οι συγκεκριμένες συμβάσεις που απέκλεισα και η αιτιολογία.' if reviewer == 'assistant' else 'Εδώ καταγράφονται χωριστά οι αποκλεισμοί που ζήτησες εσύ.'
        intro = f'<section class="group" id="{reviewer}-exclusions"><h2>{heading}</h2><p>{explanation}</p><p><strong>{count} συμβάσεις από {len(cases)} αρχικές περιπτώσεις.</strong> Διακρίνεται αν αποκλείστηκε ολόκληρη η περίπτωση ή συγκεκριμένες συμβάσεις της.</p><div class="scroll"><table><thead><tr><th>Αρχική περίπτωση</th><th>Φορέας</th><th>Ανάδοχος</th><th>Αποκλεισμένες συμβάσεις</th><th>Αποκλεισμός</th></tr></thead><tbody>{"".join(navigation)}</tbody></table></div></section>'
        return intro + '\n' + '\n'.join(blocks)

    summary, details, pending_details = [], [], []
    for group in [*data['groups'], *data.get('pending_groups', [])]:
        gid = group['group_id']
        search_text = ' '.join([group['authority_display'], group['contractor_display'], group['contractor_vat'],
                               *[str(row.get(field) or '') for row in group['rows']
                                 for field in ('reference_number', 'title', 'short_descriptions', 'units_operator')]])
        attrs = f'data-group="{gid}" data-search="{esc(search_text)}"'
        if group.get('review_status') != 'pending':
            summary.append(f'<tr {attrs}><td><a href="#group-{gid}">{gid}</a></td><td>{esc(group["authority_display"])}</td><td>{esc(group["contractor_display"])}</td><td>{group["count"]}</td><td class="number">{euros(group["total_without_vat"])}</td><td>{group["min_gap_days"]}</td></tr>')
        rows = []
        for row in group['rows']:
            rows.append(f'<tr><td>{source(row["reference_number"])}</td><td>{day(row["contract_signed_date"])}</td><td class="number">{euros(row["amount_without_vat"])}</td><td>{esc(row["title"])}</td><td>{esc(row.get("short_descriptions"))}</td><td>{esc(", ".join(row["cpv_codes"]))}</td><td>{esc(row["contract_number"])}</td><td>{esc(row["units_operator"])}</td></tr>')
        subcases = ''.join(f'<p><strong>{esc(s["label"])}</strong>: {", ".join(source(r) for r in s["references"])} · {euros(s["total_without_vat"])} χωρίς ΦΠΑ.</p>' for s in group.get('subcases', []))
        retained = {r['reference_number'] for r in group['rows']}
        evidence = ' · '.join(f'{source(d["reference"])}: σελ. {", ".join(map(str,d["pages"]))}' for d in group.get('case_review', {}).get('documents', []) if d['reference'] in retained)
        evidence = f'<p class="small">Τεκμηρίωση αντικειμένου: {evidence}</p>' if evidence else ''
        if group.get('case_review', {}).get('presentation') == 'authority_contractor':
            label = 'Συμβάσεις του Υπουργείου ανά ανάδοχο'
        else:
            label = 'Απαιτείται τεχνική διασταύρωση' if group.get('review_status') == 'pending' else ('Ένδειξη από έλεγχο συμφωνητικών' if group.get('review_status') == 'assistant_retained' else 'Αρχικό φίλτρο')
        block = f'<section class="group" id="group-{gid}" {attrs}><p class="status">{label} · {group["count"]} συμβάσεις · ελάχιστη απόσταση {group["min_gap_days"]} ημέρες</p><h2>{gid}. {esc(group["authority_display"])} → {esc(group["contractor_display"])}</h2><p>ΑΦΜ αναδόχου: <strong>{esc(group["contractor_vat"])}</strong> · σύνολο των παρακάτω συμβάσεων χωρίς ΦΠΑ: <strong>{euros(group["total_without_vat"])}</strong></p><p>{esc(group.get("note"))}</p>{subcases}{evidence}<div class="scroll"><table><thead><tr><th>Σύμβαση / πηγή ΚΗΜΔΗΣ</th><th>Υπογραφή (ΚΗΜΔΗΣ)</th><th>Αξία χωρίς ΦΠΑ</th><th>Πρωτότυπος τίτλος</th><th>Πρωτότυπη περιγραφή</th><th>CPV</th><th>Αρ. σύμβασης</th><th>Υπηρεσιακή μονάδα</th></tr></thead><tbody>{"".join(rows)}</tbody></table></div></section>'
        (pending_details if group.get('review_status') == 'pending' else details).append(block)

    # Original report styling, including its responsive and print behaviour.
    css = '''*{box-sizing:border-box}body{font-family:Arial,sans-serif;color:#202625;background:#fff;margin:0;padding:36px 5%;line-height:1.55}h1{font-size:30px;max-width:950px;line-height:1.2}h2{font-size:21px;line-height:1.35}p{max-width:1100px}a{color:#145c85}table{border-collapse:collapse;width:100%;font-size:14px;text-align:left}th,td{padding:10px 12px;border-bottom:1px solid #dfe5e2;vertical-align:top}th{background:#edf3ef;color:#173b2d}td.number{white-space:nowrap;text-align:right;font-variant-numeric:tabular-nums}.scroll{overflow-x:auto;margin:18px 0}.group{border-top:2px solid #c9d7cd;margin-top:45px;padding-top:22px;scroll-margin-top:15px}.group table{min-width:1200px}.group td:nth-child(4),.group td:nth-child(5),.exclusion-reason{min-width:250px;max-width:450px;overflow-wrap:anywhere}.status{font-size:13px;font-weight:bold;color:#356148;text-transform:uppercase;letter-spacing:.03em}input{width:min(700px,100%);padding:12px;border:1px solid #9cafa2;font-size:16px;margin-bottom:12px}.small{color:#58635d;font-size:14px}summary{cursor:pointer;font-size:19px;font-weight:bold;padding:10px 0}footer{margin-top:42px;border-top:1px solid #ddd;padding-top:15px}@media print{input,.search-label{display:none}body{padding:12px}.group{break-before:page}.scroll{overflow:visible}.group table{min-width:0;font-size:10px}.group td:nth-child(4),.group td:nth-child(5),.exclusion-reason{min-width:0}a{color:#202625}}'''
    snapshot = datetime.fromisoformat(str(data['meta']['snapshot_at'])).astimezone(TZ).strftime('%d/%m/%Y %H:%M')
    document = [f'<!doctype html><html lang="el"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Πιθανές κατατμήσεις συμβάσεων — {criteria["year"]}</title><style>{css}</style></head><body>',
                f'<h1>Πιθανές κατατμήσεις συμβάσεων<br>Ενημερωμένος έλεγχος {criteria["year"]}</h1>',
                f'<p class="small">Ανάγνωση βάσης: {snapshot}, ώρα Ελλάδας. Περίοδος υπογραφής: {day(criteria["start"])}–{day(criteria["end"])}.</p>',
                f'<p><strong>{counts["qualifying_groups"]} περιπτώσεις φορέα–αναδόχου, με {counts["grouped_contracts"]} συμβάσεις συνολικά.</strong> Σε {counts["same_day_groups"]} περιπτώσεις υπάρχουν συμβάσεις της ίδιας ημέρας.</p>',
                '<p>Κριτήρια: τουλάχιστον δύο απευθείας αναθέσεις, ίδιος φορέας και ίδιος ΑΦΜ αναδόχου, καθεμία από 20.000 έως 40.000 € χωρίς ΦΠΑ, συμπεριλαμβανομένων των ορίων. Τα ποσά είναι αξίες συμβάσεων, όχι πληρωμές. Εξαιρούνται οι ακυρωμένες και οι παλαιότερες εκδόσεις.</p>',
                f'<p class="small">{counts["source_verified_identities"]} ΑΦΜ διασταυρώθηκαν στα συμφωνητικά για την ανάλυση. {counts["missing_identity"]} εγγραφές δεν ομαδοποιήθηκαν λόγω μη τεκμηριωμένου ΑΦΜ. Οι συγκεκριμένες εγγραφές και οι εξαιρέσεις παρατίθενται στο τέλος.</p>',
                '<label class="search-label" for="search">Αναζήτηση στις περιπτώσεις</label><br><input id="search" type="search" placeholder="Φορέας, ανάδοχος, ΑΦΜ, ΑΔΑΜ ή αντικείμενο">',
                '<div class="scroll"><table><thead><tr><th>Περίπτωση</th><th>Φορέας</th><th>Ανάδοχος</th><th>Συμβάσεις</th><th>Σύνολο χωρίς ΦΠΑ</th><th>Ελάχιστη απόσταση ημερών</th></tr></thead><tbody>' + ''.join(summary) + '</tbody></table></div>',
                ''.join(details)]
    if data.get('case_reviews_applied'):
        if counts.get('object_reviewed_contracts'):
            document.insert(5, f'<p class="small">Ελέγχθηκαν το αντικείμενο και τα σχετικά στοιχεία {counts["object_reviewed_contracts"]} συμφωνητικών στις {counts["object_reviewed_cases"]} περιπτώσεις που απέμειναν μετά τις δικές σου κρίσεις. Η κύρια λίστα περιλαμβάνει τις περιπτώσεις που διατηρούνται για έρευνα. Οι περιπτώσεις που χρειάζονται τεχνική διασταύρωση και οι λόγοι αποκλεισμού των υπολοίπων εμφανίζονται παρακάτω. Η αρχική αρίθμηση διατηρείται.</p>')
        else:
            document.insert(5, f'<p class="small">Η αρχική αρίθμηση διατηρείται. Αξιολογημένες από τις παραπάνω περιπτώσεις: {counts["reviewed_groups"]}. Υπόλοιπες προς αξιολόγηση: {counts["unreviewed_groups"]}.</p>')
    exclusion_links = [f'<a href="#{reviewer}-exclusions">{label}</a>' for reviewer, label in
                       [('assistant', 'Δες τους αποκλεισμούς που αποφάσισα εγώ'), ('user', 'Δες τους αποκλεισμούς που ζήτησες εσύ')]
                       if any(e['reviewer'] == reviewer for e in data.get('case_review_exclusions', []))]
    if exclusion_links:
        document.insert(-2, '<p>' + ' · '.join(exclusion_links) + '</p>')
    if pending_details:
        document.append('<section class="group"><h2>Περιπτώσεις που χρειάζονται τεχνική διασταύρωση</h2><p>Οι παρακάτω περιπτώσεις δεν προσμετρώνται στην κύρια λίστα.</p></section>')
        document.extend(pending_details)
    if data.get('document_value_corrections'):
        document.append('<section class="group"><h2>Διαφορά ποσού από το συμφωνητικό</h2><p>Η παρακάτω αξία χρησιμοποιείται μόνο στην έρευνα. Διατηρείται η αρχική τιμή της βάσης.</p><div class="scroll"><table><thead><tr><th>ΑΔΑΜ</th><th>Τιμή στη βάση</th><th>Χωρίς ΦΠΑ στο συμφωνητικό</th><th>Τεκμήριο</th></tr></thead><tbody>')
        for correction in data['document_value_corrections']:
            document.append(f'<tr><td>{source(correction["reference"])}</td><td>{euros(correction["before"])}</td><td>{euros(correction["after"])}</td><td>Σελ. {correction["source_page"]}: {esc(correction["reason"])}</td></tr>')
        document.append('</tbody></table></div></section>')
    document.append(exclusions_report('assistant', 'Αποκλεισμοί που αποφάσισα εγώ'))
    document.append(exclusions_report('user', 'Αποκλεισμοί που ζήτησες εσύ'))
    document.append('<section class="group"><h2>Διασταύρωση ΑΦΜ στα συμφωνητικά</h2><div class="scroll"><table><thead><tr><th>ΑΔΑΜ</th><th>ΑΦΜ στη βάση</th><th>ΑΦΜ στο συμφωνητικό</th></tr></thead><tbody>')
    for identity in data['identity_review_decisions']:
        document.append(f'<tr><td>{source(identity["reference"])}</td><td>{esc(identity["expected"]["beneficiary_vat_number"])}</td><td>{esc(identity["contractor_vat"])}</td></tr>')
    document.append('</tbody></table></div></section>')
    document.append('<section class="group"><h2>Επανεξέταση αναρτήσεων με κοινή διαδικασία</h2><div class="scroll"><table><thead><tr><th>Παλαιότερη ανάρτηση</th><th>Νεότερη ανάρτηση</th><th>Εύρημα ελέγχου</th></tr></thead><tbody>')
    for decision in data['document_review_decisions']:
        document.append(f'<tr><td>{source(decision["earlier"])}</td><td>{source(decision["later"])}</td><td>{esc(decision["reason"])}</td></tr>')
    document.append('</tbody></table></div></section>')
    document.append('<section class="group"><h2>Εγγραφές που δεν προσμετρώνται πλέον</h2><div class="scroll"><table><thead><tr><th>ΑΔΑΜ</th><th>Αιτία</th></tr></thead><tbody>')
    for change in data['changes_from_previous_raw_results']:
        document.append(f'<tr><td>{source(change["reference"])}</td><td>{esc(change["reason"])}</td></tr>')
    document.append('</tbody></table></div></section>')
    document.append('<section class="group"><h2>Εγγραφές χωρίς τεκμηριωμένο ΑΦΜ</h2><div class="scroll"><table><thead><tr><th>ΑΔΑΜ</th><th>Ανάδοχος</th><th>ΑΦΜ στη βάση</th></tr></thead><tbody>')
    for row in data['missing_identity']:
        document.append(f'<tr><td>{source(row["reference_number"])}</td><td>{esc(row["beneficiary_name"])}</td><td>{esc(row["beneficiary_vat_number"])}</td></tr>')
    document.append('</tbody></table></div></section>')
    document.append('<footer class="small">Η λίστα αφορά τις συλλεγμένες συμβάσεις που πληρούν το φίλτρο έρευνας. Δεν συνιστά διαπίστωση παράβασης. Τα ΑΔΑΜ ανοίγουν τα πρωτότυπα συμφωνητικά στο ΚΗΜΔΗΣ.</footer>')
    document.append(r'''<script>const normalize=s=>s.normalize("NFD").replace(/[\u0300-\u036f]/g,"").toLocaleLowerCase("el").replaceAll("ς","σ");document.querySelector("#search").addEventListener("input",e=>{const q=normalize(e.target.value.trim());document.querySelectorAll("[data-search]").forEach(s=>s.hidden=!normalize(s.dataset.search).includes(q));});</script></body></html>''')
    return '\n'.join(document) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--year', type=int, default=datetime.now(TZ).year)
    parser.add_argument('--snapshot-file', type=Path, help='Use a saved database snapshot without connecting')
    parser.add_argument('--reviews-file', type=Path, help='Explicit source-backed decisions for repostings')
    parser.add_argument('--previous-file', type=Path, default=ROOT / 'state/research/contract-splitting-2026-12-02/query-snapshot.json')
    parser.add_argument('--output-dir', type=Path)
    args = parser.parse_args()
    output = args.output_dir or ROOT / 'exports' / f'contract-splitting-{args.year}' / datetime.now(TZ).strftime('%Y%m%dT%H%M%S%f')
    output.mkdir(parents=True, exist_ok=True)
    raw = json.loads(args.snapshot_file.read_text()) if args.snapshot_file else load_database()
    snapshot_path = output / 'database-snapshot.json'
    if not args.snapshot_file or snapshot_path.resolve() != args.snapshot_file.resolve():
        write_json(snapshot_path, raw)
    reviewed = json.loads(args.reviews_file.read_text()) if args.reviews_file else {}
    reviews = reviewed.get('posting_decisions', []) if isinstance(reviewed, dict) else reviewed
    annotations = reviewed.get('group_annotations', []) if isinstance(reviewed, dict) else []
    identities = reviewed.get('identity_reviews', []) if isinstance(reviewed, dict) else []
    previous = json.loads(args.previous_file.read_text()) if args.previous_file.exists() else {}
    data = analyse(hydrated(raw), args.year, Decimal('20000'), Decimal('40000'), reviews, previous, annotations, identities)
    data = apply_case_reviews(data, reviewed.get('case_reviews') if isinstance(reviewed, dict) else None)
    data['meta']['script_sha256'] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    write_json(output / 'results.json', data)
    command = ['.fireprotection/bin/python', 'scripts/research_contract_splitting.py', '--year', str(args.year),
               '--snapshot-file', str(snapshot_path)]
    if args.reviews_file:
        command += ['--reviews-file', str(args.reviews_file)]
    (output / 'results.md').write_text(markdown(data, shlex.join(command)))
    (output / 'results.html').write_text(html_report(data))
    print(json.dumps({'counts': data['counts'], 'output': str(output), 'groups': [
        {k: v for k, v in g.items() if k not in ('rows', 'pairs', 'authority_source_names')}
        for g in data['groups']]}, ensure_ascii=False, indent=2, default=encoded))


if __name__ == '__main__':
    main()
