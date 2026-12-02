import importlib.util
import json
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import psycopg2
import psycopg2.extras

ROOT = Path('/Users/troboukis/Code/fire_protection_2026')
spec = importlib.util.spec_from_file_location('yearly_builder', ROOT / 'scripts/reports/yearly-report-2026/build_yearly_report.py')
builder = importlib.util.module_from_spec(spec)
spec.loader.exec_module(builder)

def encoded(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(type(value).__name__)

conn = psycopg2.connect(builder.database_url(), connect_timeout=20)
try:
    conn.set_session(isolation_level='REPEATABLE READ', readonly=True)
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SET LOCAL statement_timeout = '90s'")
        cur.execute("SELECT now() AS snapshot_at, current_setting('transaction_read_only') AS read_only, (now() AT TIME ZONE 'Europe/Athens')::date AS snapshot_date")
        meta = dict(cur.fetchone())
        assert meta['read_only'] == 'on'
        params = {'snap': meta['snapshot_at'].isoformat()}
        procurement_sql = builder.SQL['procurement'].replace('p.organization_key, p.municipality_key', 'p.organization_vat_number, p.submission_at, p.auction_ref_no, p.notice_reference_number, p.budget, p.contract_budget, p.organization_key, p.municipality_key')
        datasets = {}
        for key in ['procurement', 'organization', 'municipality', 'region', 'cpv']:
            cur.execute(procurement_sql if key == 'procurement' else builder.SQL[key], params)
            datasets[key] = [dict(row) for row in cur.fetchall()]
        end = min(meta['snapshot_date'], date(2026, 12, 31))
        canonical = builder.dedupe_contracts(datasets['procurement'])
        scoped = [row for row in canonical if row['reference_number'] not in builder.EXCLUDED_CONTRACT_REFERENCES
                  and row['contract_signed_date'] and date(2026, 1, 1) <= row['contract_signed_date'] <= end]
        direct = [row for row in scoped if builder.procedure_label(row['procedure_type_value']) == 'Απευθείας Ανάθεση']
        eligible = [row for row in direct if row['amount_without_vat'] is not None and Decimal('20000') <= row['amount_without_vat'] <= Decimal('40000')]
        orgs = {row['organization_key']: row for row in datasets['organization']}
        munis = {row['municipality_key']: row for row in datasets['municipality']}
        regions = {row['region_key']: row for row in datasets['region']}
        cpvs = defaultdict(list)
        for row in datasets['cpv']:
            cpvs[row['procurement_id']].append({'code': row['cpv_key'], 'label': row['cpv_value']})
        groups = defaultdict(list)
        missing_identity = []
        for row in eligible:
            org = orgs.get(row['organization_key'], {})
            row['authority_label'] = builder.authority_label(row, orgs, munis, regions)
            row['authority_source_name'] = org.get('organization_value')
            row['cpvs'] = cpvs[row['id']]
            row['contract_type_label'] = builder.contract_type_label(row['contract_type'])
            vat = ''.join(c for c in (row['beneficiary_vat_number'] or '') if c.isdigit())
            row['contractor_vat_normalized'] = vat
            authority_vat = ''.join(c for c in (row['organization_vat_number'] or '') if c.isdigit())
            row['authority_vat_normalized'] = authority_vat
            if len(authority_vat) == 9:
                authority_key = 'vat:' + authority_vat
            elif row['organization_key']:
                authority_key = 'organization:' + row['organization_key']
            elif row['canonical_owner_scope'] == 'municipality' and row['municipality_key']:
                authority_key = 'municipality:' + row['municipality_key']
            elif row['canonical_owner_scope'] == 'region' and row['region_key']:
                authority_key = 'region:' + row['region_key']
            else:
                authority_key = None
            row['authority_identity'] = authority_key
            if not authority_key or len(vat) != 9:
                missing_identity.append(row)
                continue
            groups[(authority_key, vat)].append(row)
        qualifying = []
        for (org_key, vat), rows in groups.items():
            if len(rows) < 2:
                continue
            rows.sort(key=lambda row: (row['contract_signed_date'], row['reference_number'] or ''))
            gaps = [(rows[j]['contract_signed_date'] - rows[i]['contract_signed_date']).days for i in range(len(rows)) for j in range(i + 1, len(rows))]
            qualifying.append({'authority_identity': org_key, 'contractor_vat': vat,
                'authority_labels': sorted(set(row['authority_label'] for row in rows)),
                'contractor_names': sorted(set(row['beneficiary_name'] or '' for row in rows)),
                'count': len(rows), 'total_without_vat': sum((row['amount_without_vat'] for row in rows), Decimal(0)),
                'first_signed': rows[0]['contract_signed_date'], 'last_signed': rows[-1]['contract_signed_date'],
                'min_gap_days': min(gaps), 'rows': rows})
        qualifying.sort(key=lambda group: (-group['count'], -group['total_without_vat']))
        for index, group in enumerate(qualifying, 1):
            group['group_id'] = index
        candidate_ids = [row['id'] for group in qualifying for row in group['rows']]
        if candidate_ids:
            cur.execute('SELECT procurement_id, id, amount_without_vat, amount_with_vat, beneficiary_vat_number, beneficiary_name FROM public.payment WHERE procurement_id = ANY(%s) ORDER BY procurement_id, id', (candidate_ids,))
            payment_rows = [dict(row) for row in cur.fetchall()]
        else:
            payment_rows = []
        result = {'meta': meta, 'criteria': {'year': 2026, 'start': date(2026, 1, 1), 'end': end, 'minimum_without_vat': '20000', 'maximum_without_vat': '40000', 'minimum_contracts': 2, 'grouping': ['organization_key', 'contractor_vat_normalized'], 'amount_basis': 'first payment row by id, as yearly report', 'deduplication': 'yearly report active terminal canonical records'},
            'counts': {'all_loaded': len(datasets['procurement']), 'canonical': len(canonical), 'year_2026': len(scoped), 'direct_2026': len(direct), 'in_amount_band': len(eligible), 'missing_identity': len(missing_identity), 'qualifying_groups': len(qualifying), 'grouped_contracts': len(candidate_ids)},
            'groups': qualifying, 'all_in_amount_band': eligible, 'missing_identity': missing_identity, 'candidate_payment_rows': payment_rows}
        output = Path('/private/tmp/firewatch_splitting_2026_live.json')
        output.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=encoded) + '\n')
        print(json.dumps({'meta': meta, 'counts': result['counts'], 'output': str(output), 'groups': [{key: value for key, value in group.items() if key != 'rows'} for group in qualifying]}, ensure_ascii=False, indent=2, default=encoded))
    conn.rollback()
finally:
    conn.close()
