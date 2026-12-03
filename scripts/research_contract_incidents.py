"""Read-only export of grouped direct-award incidents in four requested tables.

No document assessments, manual identity corrections or previous research
decisions are used. Run from the repository root with .fireprotection/bin/python.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
import html
import json
from pathlib import Path
import shutil
from zoneinfo import ZoneInfo

from dotenv import dotenv_values
import psycopg2
from psycopg2.extras import RealDictCursor


ROOT = Path(__file__).resolve().parents[1]
TZ = ZoneInfo('Europe/Athens')
CATEGORIES = (
    ('1a', '1α. Ίδια ημέρα — ίδιο ποσό'),
    ('1b', '1β. Ίδια ημέρα — διαφορετικά ποσά'),
    ('2a', '2α. Εντός 30 ημερών — ίδιο ποσό'),
    ('2b', '2β. Εντός 30 ημερών — διαφορετικά ποσά'),
)
REPORT = ROOT / 'state/research/contract-splitting-2026-12-02/contract-splitting-2026.html'
EXCLUSIONS = ROOT / 'state/research/contract-splitting-2026-12-02/pair-exclusions.json'

# Version checks inspect all stored contracts, including successors outside the
# selected year or amount range. The amount is the stored contract value, using
# the same first-amount-row convention as the annual report.
ELIGIBLE_SQL = """
WITH source AS (
    SELECT p.id, p.reference_number, p.title, p.short_descriptions,
           p.contract_signed_date, p.organization_key, p.organization_vat_number,
           p.units_operator, p.contract_number, p.procedure_type_value,
           p.cancelled, p.next_ref_no, p.prev_reference_no,
           fp.amount_without_vat, fp.amount_with_vat,
           fp.beneficiary_vat_number, fp.beneficiary_name, fp.amount_rows,
           regexp_replace(regexp_replace(upper(coalesce(p.organization_vat_number,'')),
               '[[:space:].-]', '', 'g'), '^EL', '') AS authority_vat,
           regexp_replace(regexp_replace(upper(coalesce(fp.beneficiary_vat_number,'')),
               '[[:space:].-]', '', 'g'), '^EL', '') AS contractor_vat,
           CASE
             WHEN p.canonical_owner_scope='municipality' AND m.name IS NOT NULL THEN 'ΔΗΜΟΣ '||m.name
             WHEN p.canonical_owner_scope='region' AND r.name IS NOT NULL THEN 'ΠΕΡΙΦΕΡΕΙΑ '||r.name
             WHEN o.authority_scope='municipality' AND m.name IS NOT NULL THEN 'ΔΗΜΟΣ '||m.name
             WHEN o.authority_scope IN ('region','decentralized') AND r.name IS NOT NULL THEN 'ΠΕΡΙΦΕΡΕΙΑ '||r.name
             ELSE coalesce(o.name, 'ΔΗΜΟΣ '||m.name, 'ΠΕΡΙΦΕΡΕΙΑ '||r.name)
           END AS authority_name
    FROM public.procurement p
    LEFT JOIN LATERAL (
        SELECT py.amount_without_vat, py.amount_with_vat,
               py.beneficiary_vat_number, py.beneficiary_name,
               count(*) OVER () AS amount_rows
        FROM public.payment py
        WHERE py.procurement_id=p.id AND py.created_at <= %(snapshot_at)s
        ORDER BY py.id LIMIT 1
    ) fp ON true
    LEFT JOIN LATERAL (
        SELECT coalesce(nullif(btrim(organization_normalized_value),''),
                        nullif(btrim(organization_value),'')) AS name, authority_scope
        FROM public.organization WHERE organization_key=p.organization_key ORDER BY id LIMIT 1
    ) o ON true
    LEFT JOIN LATERAL (
        SELECT coalesce(nullif(btrim(municipality_normalized_value),''),
                        nullif(btrim(municipality_value),'')) AS name
        FROM public.municipality WHERE municipality_key=p.municipality_key ORDER BY id LIMIT 1
    ) m ON true
    LEFT JOIN LATERAL (
        SELECT coalesce(nullif(btrim(region_normalized_value),''),
                        nullif(btrim(region_value),'')) AS name
        FROM public.region WHERE region_key=p.region_key ORDER BY id LIMIT 1
    ) r ON true
    WHERE p.created_at <= %(snapshot_at)s
      AND p.cancelled IS FALSE
      AND nullif(btrim(p.next_ref_no),'') IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM public.procurement successor
          WHERE nullif(btrim(successor.prev_reference_no),'')=p.reference_number
            AND successor.created_at <= %(snapshot_at)s
      )
), current_contracts AS (
    SELECT DISTINCT ON (reference_number) * FROM source
    WHERE nullif(btrim(reference_number),'') IS NOT NULL
    ORDER BY reference_number, id DESC
), eligible AS (
    SELECT *, CASE WHEN authority_vat ~ '^[0-9]{9}$' THEN 'vat:'||authority_vat
                   WHEN nullif(btrim(organization_key),'') IS NOT NULL THEN 'organization:'||organization_key
              END AS authority_identity
    FROM current_contracts
    WHERE contract_signed_date BETWEEN %(start)s AND %(end)s
      AND amount_without_vat BETWEEN %(minimum)s AND %(maximum)s
      AND procedure_type_value ILIKE %(procedure)s
)
"""


def encoded(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(type(value).__name__)


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=encoded) + '\n')


def load_database(year, minimum, maximum):
    connection = psycopg2.connect(dotenv_values(ROOT / '.env')['DATABASE_URL'],
                                  connect_timeout=20, application_name='firewatch_contract_incidents_readonly')
    try:
        connection.set_session(isolation_level='REPEATABLE READ', readonly=True)
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute("SET LOCAL statement_timeout = '90s'")
            cursor.execute("SELECT now() AS snapshot_at, (now() AT TIME ZONE 'Europe/Athens')::date AS snapshot_date, current_setting('transaction_read_only') AS read_only")
            meta = dict(cursor.fetchone())
            assert meta['read_only'] == 'on'
            params = dict(snapshot_at=meta['snapshot_at'], start=date(year, 1, 1),
                          end=min(date(year, 12, 31), meta['snapshot_date']),
                          minimum=minimum, maximum=maximum, procedure='%απευθείας ανάθεση%')
            if params['end'] < params['start']:
                raise ValueError('Το έτος είναι μεταγενέστερο της ανάγνωσης της βάσης')
            cursor.execute(ELIGIBLE_SQL + 'SELECT * FROM eligible ORDER BY authority_identity,contractor_vat,contract_signed_date,reference_number', params)
            contracts = [dict(row) for row in cursor.fetchall()]
        connection.rollback()
        return dict(meta=meta, criteria=params, contracts=contracts)
    finally:
        connection.close()


def valid_identity(row):
    vat = row.get('contractor_vat') or ''
    return bool(row.get('authority_identity') and len(vat) == 9 and vat.isascii() and vat.isdigit())


def signed(row):
    return date.fromisoformat(str(row['contract_signed_date']))


def amount(row):
    return Decimal(str(row['amount_without_vat']))


def successive_incidents(rows):
    """Keep a chain together while consecutive signatures are <=30 days apart."""
    current = []
    for row in sorted(rows, key=lambda r: (signed(r), r['reference_number'])):
        if current and (signed(row) - signed(current[-1])).days > 30:
            yield current
            current = []
        current.append(row)
    if current:
        yield current


def classify_incidents(contracts):
    """Assign whole incidents once, giving same-day signatures precedence."""
    by_day, by_contractor = defaultdict(list), defaultdict(list)
    for row in contracts:
        if not valid_identity(row):
            continue
        key = (row['authority_identity'], row['contractor_vat'])
        by_day[key + (signed(row),)].append(row)
        by_contractor[key].append(row)
    groups = {code: [] for code, _ in CATEGORIES}
    assigned = set()
    for rows in by_day.values():
        if len(rows) < 2:
            continue
        code = '1a' if len({amount(row) for row in rows}) == 1 else '1b'
        groups[code].append(rows)
        assigned.update(row['reference_number'] for row in rows)
    for rows in by_contractor.values():
        remaining = [row for row in rows if row['reference_number'] not in assigned]
        for group in successive_incidents(remaining):
            if len({signed(row) for row in group}) < 2:
                continue
            code = '2a' if len({amount(row) for row in group}) == 1 else '2b'
            groups[code].append(group)
            assigned.update(row['reference_number'] for row in group)
    result = []
    for code, title in CATEGORIES:
        incidents = []
        for rows in groups[code]:
            rows = sorted(rows, key=lambda r: (signed(r), r['reference_number']))
            first = rows[0]
            refs = [row['reference_number'] for row in rows]
            incidents.append(dict(
                id=f'{code}-{refs[0]}-{refs[-1]}',
                authority_identity=first['authority_identity'], authority_name=first.get('authority_name'),
                contractor_vat=first['contractor_vat'], contractor_name=first.get('beneficiary_name'),
                start=signed(first), end=signed(rows[-1]), references=refs, contract_count=len(refs),
                common_amount=amount(first) if code.endswith('a') else None,
                total_without_vat=sum((amount(row) for row in rows), Decimal(0)),
            ))
        incidents.sort(key=lambda i: (i['authority_name'] or '', i['contractor_vat'], i['start'],
                                      i['common_amount'] or Decimal(0), i['references']))
        used = {ref for incident in incidents for ref in incident['references']}
        result.append(dict(code=code, title=title, incidents=incidents,
                           incident_count=len(incidents), contract_count=len(used)))
    validate_exclusive_assignment(result)
    return result


def validate_exclusive_assignment(categories):
    references = [ref for category in categories for incident in category['incidents']
                  for ref in incident['references']]
    if len(references) != len(set(references)):
        raise ValueError('Σύμβαση επαναλαμβάνεται σε περισσότερες από μία καταχωρίσεις')


def apply_amount_corrections(contracts, corrections, criteria):
    """Replace a recorded net value only where an explicit, documented correction names it.

    The recorded value must still match the correction's recorded value, so a
    changed source record cannot be silently overwritten by a stale correction.
    A corrected value outside the selected amount range removes the contract.
    """
    by_reference = {entry['reference']: entry for entry in corrections}
    minimum, maximum = criteria.get('minimum'), criteria.get('maximum')
    selected, applied = [], []
    for row in contracts:
        entry = by_reference.get(row['reference_number'])
        if entry:
            recorded = amount(row)
            if recorded != Decimal(str(entry['recorded_amount_without_vat'])):
                raise ValueError(f"Η καταγεγραμμένη αξία της {row['reference_number']} άλλαξε· χρειάζεται νέος έλεγχος της διόρθωσης")
            row = dict(row, amount_without_vat=Decimal(str(entry['amount_without_vat'])),
                       recorded_amount_without_vat=recorded)
            applied.append(dict(entry))
            if ((minimum is not None and amount(row) < Decimal(str(minimum)))
                    or (maximum is not None and amount(row) > Decimal(str(maximum)))):
                continue
        selected.append(row)
    return selected, applied


def analyse(snapshot, exclusions=(), corrections=()):
    contracts = snapshot['contracts']
    if any(row['amount_rows'] != 1 for row in contracts):
        raise ValueError('Υπάρχει σύμβαση με περισσότερες από μία εγγραφές αξίας· χρειάζεται έλεγχος πριν συγκριθούν τα ποσά')
    refs = [row['reference_number'] for row in contracts]
    if len(set(refs)) != len(refs):
        raise ValueError('Διπλό ΑΔΑΜ στην εξαγωγή')
    excluded = {entry['reference'] for entry in exclusions}
    selected, applied_corrections = apply_amount_corrections(
        [row for row in contracts if row['reference_number'] not in excluded],
        corrections, snapshot.get('criteria') or {})
    categories = classify_incidents(selected)
    matched = {ref for category in categories for incident in category['incidents'] for ref in incident['references']}
    return dict(
        meta=snapshot['meta'], criteria=snapshot['criteria'], categories=categories,
        contracts={row['reference_number']: row for row in selected if row['reference_number'] in matched},
        counts=dict(amount_band_contracts=len(contracts),
                    incident_rows=sum(category['incident_count'] for category in categories),
                    matched_contracts=len(matched)),
        user_exclusions=list(exclusions),
        amount_corrections=applied_corrections,
        unusable_identity=[row for row in selected if not valid_identity(row)],
        grouping=dict(same_day='whole authority/contractor/date groups; all amounts equal or mixed',
                      successive='unassigned contracts only; consecutive signatures <=30 days stay together',
                      assignment_priority=['same_day', 'successive_unassigned'],
                      exclusive_contract_assignment=True),
    )


def euros(value):
    return f'{Decimal(str(value)):,.2f}'.replace(',', '\0').replace('.', ',').replace('\0', '.') + ' €'


def frontend_data(data):
    """Publish only the requested table fields and original contract titles."""
    validate_exclusive_assignment(data['categories'])
    categories = {}
    for category in data['categories']:
        rows = []
        for incident in category['incidents']:
            rows.append(dict(
                id=incident['id'], authority=incident['authority_name'], contractor=incident['contractor_name'],
                signed_date=str(incident['start'])[:10], amount_without_vat=incident['common_amount'],
                contracts=[dict(adam=ref, signed_date=str(data['contracts'][ref]['contract_signed_date'])[:10],
                                amount_without_vat=data['contracts'][ref]['amount_without_vat'],
                                title=data['contracts'][ref].get('title') or '') for ref in incident['references']],
            ))
        categories[category['code']] = dict(incident_count=len(rows), contract_count=category['contract_count'], rows=rows)
    return dict(snapshot_at=data['meta']['snapshot_at'], year=int(str(data['criteria']['start'])[:4]),
                minimum_without_vat=data['criteria']['minimum'], maximum_without_vat=data['criteria']['maximum'],
                categories=categories)


def render_html(data):
    validate_exclusive_assignment(data['categories'])
    esc = lambda value: html.escape(str(value or '—'), quote=True)
    day = lambda value: date.fromisoformat(str(value)[:10]).strftime('%d/%m/%Y')
    headers = {
        '1a': ['Φορέας', 'Ανάδοχος', 'Ημ/νία υπογραφής', 'Ποσό κάθε σύμβασης', 'ΑΔΑΜ (ποσό)'],
        '1b': ['Φορέας', 'Ανάδοχος', 'Ημ/νία υπογραφής', 'ΑΔΑΜ (ποσό)'],
        '2a': ['Φορέας', 'Ανάδοχος', 'Ποσό', 'ΑΔΑΜ (ημερομηνία)'],
        '2b': ['Φορέας', 'Ανάδοχος', 'ΑΔΑΜ (ημερομηνία / ποσό)'],
    }
    tables = []
    for category in data['categories']:
        code = category['code']
        rows = []
        for incident in category['incidents']:
            entries = []
            for ref in incident['references']:
                contract = data['contracts'][ref]
                detail = (euros(contract['amount_without_vat']) if code.startswith('1') else
                          day(contract['contract_signed_date']) if code == '2a' else
                          day(contract['contract_signed_date']) + ' / ' + euros(contract['amount_without_vat']))
                url = 'https://cerpp.eprocurement.gov.gr/khmdhs-opendata/contract/attachment/' + ref
                entries.append(f'<span class="contract-entry"><a href="{esc(url)}" data-contract-title="{esc(contract.get("title") or "")}">{esc(ref)}</a> ({esc(detail)})</span>')
            cells = [esc(incident['authority_name']), esc(incident['contractor_name'])]
            if code.startswith('1'):
                cells.append(day(incident['start']))
            if code.endswith('a'):
                cells.append(euros(incident['common_amount']))
            cells.append(', '.join(entries))
            search = ' '.join(str(value or '') for ref in incident['references']
                              for value in (data['contracts'][ref].get('authority_name'),
                                            data['contracts'][ref].get('beneficiary_name'),
                                            data['contracts'][ref].get('authority_vat'),
                                            data['contracts'][ref].get('contractor_vat'), ref))
            rows.append(f'<tr id="incident-{esc(incident["id"])}" data-incident="{esc(incident["id"])}" data-contract-count="{incident["contract_count"]}" data-search="{esc(search)}">' + ''.join('<td>' + cell + '</td>' for cell in cells) + '</tr>')
        table_head = ''.join(f'<th>{header}</th>' for header in headers[code])
        body = ''.join(rows) if rows else f'<tr><td colspan="{len(headers[code])}">Δεν βρέθηκαν περιστατικά σε αυτή την κατηγορία.</td></tr>'
        tables.append(f'<section id="category-{code}"><h2>{esc(category["title"])}</h2><p>{category["incident_count"]} περιστατικά · {category["contract_count"]} διαφορετικές συμβάσεις</p><div class="scroll"><table><thead><tr>{table_head}</tr></thead><tbody>{body}</tbody></table></div></section>')
    criteria = data['criteria']
    snapshot = datetime.fromisoformat(str(data['meta']['snapshot_at'])).astimezone(TZ).strftime('%d/%m/%Y %H:%M')
    return f'''<!doctype html>
<html lang="el"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Έρευνα για την κατάτμηση απευθείας αναθέσεων {str(criteria['start'])[:4]}</title>
<style>*{{box-sizing:border-box}}body{{font-family:Arial,sans-serif;margin:0;padding:30px 4%;color:#202625;line-height:1.55}}h1{{font-size:28px;line-height:1.25}}h2{{font-size:23px}}p{{max-width:1150px}}a{{color:#145c85}}.secondary{{color:#52605a;font-size:13px}}section{{margin-top:35px;padding-top:16px;border-top:2px solid #c9d7cd;scroll-margin-top:16px}}.scroll{{overflow-x:auto}}table{{border-collapse:collapse;width:100%;font-size:14px;text-align:left}}th,td{{padding:12px;border-bottom:1px solid #dfe5e2;vertical-align:top}}th{{background:#edf3ef}}td:first-child,td:nth-child(2){{min-width:170px;max-width:300px;overflow-wrap:anywhere}}td:last-child{{min-width:440px}}.contract-entry{{display:inline-block;white-space:nowrap;margin-bottom:6px}}input{{display:block;width:min(760px,100%);padding:11px;margin:8px 0 20px;font-size:16px;border:1px solid #9cafa2}}@media print{{input,label{{display:none}}body{{padding:12px}}.scroll{{overflow:visible}}table{{font-size:10px}}td:first-child,td:nth-child(2),td:last-child{{min-width:0}}.contract-entry{{white-space:normal}}}}</style>
<style>.contract-tooltip{{position:fixed;z-index:1000;max-width:min(560px,calc(100vw - 24px));padding:10px 12px;border-radius:4px;background:#202625;color:#fff;font-size:14px;line-height:1.45;overflow-wrap:anywhere;pointer-events:none}}@media print{{.contract-tooltip{{display:none}}}}</style>
</head><body><h1>Έρευνα για την κατάτμηση απευθείας αναθέσεων {str(criteria['start'])[:4]}</h1>
<p>Απευθείας αναθέσεις με υπογραφή από {day(criteria['start'])} έως {day(criteria['end'])}, αξίας <strong>{euros(criteria['minimum'])} έως {euros(criteria['maximum'])} χωρίς ΦΠΑ</strong> η καθεμία. Περιλαμβάνονται μόνο οι μη ακυρωμένες, τελευταίες αποθηκευμένες εκδόσεις.</p>
<p>Κάθε σύμβαση εμφανίζεται μία μόνο φορά. Πρώτα καταγράφονται οι αναθέσεις της ίδιας ημέρας: στη 1α όταν όλα τα ποσά είναι ίδια και στη 1β όταν διαφέρουν. Οι 2α και 2β περιλαμβάνουν μόνο τις συμβάσεις που δεν έχουν ήδη καταγραφεί στους δύο πρώτους πίνακες, με υπογραφές σε διαφορετικές ημέρες. Διαδοχικές αναθέσεις με απόσταση έως 30 ημερών παραμένουν σε ένα ενιαίο περιστατικό, ακόμη κι αν η συνολική διάρκειά του ξεπερνά τις 30 ημέρες.</p>
<p class="secondary">Ανάγνωση βάσης: {snapshot}, ώρα Ελλάδας. Τα ποσά είναι αξίες συμβάσεων χωρίς ΦΠΑ.</p>
<label for="search">Αναζήτηση με φορέα, ανάδοχο, ΑΦΜ ή ΑΔΑΜ</label><input id="search" type="search">
{''.join(tables)}
<p class="secondary">Δεν ομαδοποιήθηκαν {len(data['unusable_identity'])} εγγραφές χωρίς επαρκή στοιχεία ταυτοποίησης αναδόχου. Τα ΑΔΑΜ ανοίγουν τα αντίστοιχα συμφωνητικά στο ΚΗΜΔΗΣ.</p>
{''.join(f'<p class="secondary">Η αξία χωρίς ΦΠΑ της {esc(entry["reference"])} είναι {euros(entry["amount_without_vat"])} σύμφωνα με το συμφωνητικό· στο ΚΗΜΔΗΣ έχει καταχωριστεί {euros(entry["recorded_amount_without_vat"])}.</p>' for entry in data.get('amount_corrections', []))}
<div id="contract-tooltip" class="contract-tooltip" role="tooltip" hidden></div>
<script>
const tooltip=document.querySelector('#contract-tooltip');let tooltipAnchor=null;
function hideTooltip(){{tooltip.hidden=true;if(tooltipAnchor)tooltipAnchor.removeAttribute('aria-describedby');tooltipAnchor=null;}}
function showTooltip(anchor){{
    hideTooltip();const title=anchor.dataset.contractTitle;if(!title)return;
    tooltipAnchor=anchor;tooltip.textContent=title;tooltip.hidden=false;anchor.setAttribute('aria-describedby',tooltip.id);
    const rect=anchor.getBoundingClientRect();const width=tooltip.offsetWidth;const height=tooltip.offsetHeight;
    const left=Math.max(12,Math.min(rect.left+(rect.width-width)/2,window.innerWidth-width-12));
    let top=rect.top-height-8;if(top<8)top=rect.bottom+8;
    tooltip.style.left=left+'px';tooltip.style.top=Math.max(8,Math.min(top,window.innerHeight-height-8))+'px';
}}
document.querySelectorAll('a[data-contract-title]').forEach(anchor=>{{
    anchor.addEventListener('pointerenter',()=>showTooltip(anchor));
    anchor.addEventListener('pointerleave',()=>{{if(tooltipAnchor===anchor&&document.activeElement!==anchor)hideTooltip();}});
    anchor.addEventListener('focus',()=>showTooltip(anchor));
    anchor.addEventListener('blur',()=>{{if(tooltipAnchor===anchor)hideTooltip();}});
}});
document.addEventListener('keydown',e=>{{if(e.key==='Escape')hideTooltip();}});
window.addEventListener('scroll',hideTooltip,true);window.addEventListener('resize',hideTooltip);
const normalize=s=>s.normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLocaleLowerCase('el').replaceAll('ς','σ');document.querySelector('#search').addEventListener('input',e=>{{hideTooltip();const q=normalize(e.target.value.trim());document.querySelectorAll('[data-incident]').forEach(row=>row.hidden=!normalize(row.dataset.search).includes(q));}});
</script>
</body></html>'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--year', type=int, default=datetime.now(TZ).year)
    parser.add_argument('--minimum', type=Decimal, default=Decimal('20000'))
    parser.add_argument('--maximum', type=Decimal, default=Decimal('40000'))
    parser.add_argument('--snapshot-file', type=Path)
    parser.add_argument('--exclusions-file', type=Path, default=EXCLUSIONS)
    parser.add_argument('--output-dir', type=Path)
    parser.add_argument('--html-output', type=Path, default=REPORT)
    parser.add_argument('--frontend-output', type=Path, help='Also export the public fields for the annual-report tables')
    args = parser.parse_args()
    if args.minimum > args.maximum:
        parser.error('Το κάτω όριο είναι μεγαλύτερο από το πάνω όριο')
    output = args.output_dir or ROOT / 'exports' / f'contract-incidents-{args.year}' / datetime.now(TZ).strftime('%Y%m%dT%H%M%S')
    output.mkdir(parents=True, exist_ok=True)
    snapshot = json.loads(args.snapshot_file.read_text()) if args.snapshot_file else load_database(args.year, args.minimum, args.maximum)
    # Legacy snapshots may also contain obsolete comparison outputs. Preserve
    # the database records and metadata without importing those calculations.
    source = {key: snapshot[key] for key in ('meta', 'criteria', 'contracts')}
    write_json(output / 'database-snapshot.json', source)
    decisions = json.loads(args.exclusions_file.read_text()) if args.exclusions_file.exists() else {}
    result = analyse(source, decisions.get('excluded_contracts', []), decisions.get('amount_corrections', []))
    write_json(output / 'results.json', result)
    if args.frontend_output:
        args.frontend_output.parent.mkdir(parents=True, exist_ok=True)
        write_json(args.frontend_output, frontend_data(result))
    (output / 'query.sql').write_text(ELIGIBLE_SQL + 'SELECT * FROM eligible;\n')
    report = render_html(result)
    (output / 'results.html').write_text(report)
    if args.html_output.exists() and not (output / 'previous-report.html').exists():
        shutil.copy2(args.html_output, output / 'previous-report.html')
    args.html_output.parent.mkdir(parents=True, exist_ok=True)
    args.html_output.write_text(report)
    print(json.dumps(dict(output=str(output), html=str(args.html_output), counts=result['counts'],
                          categories=[{key:value for key,value in category.items() if key != 'incidents'}
                                      for category in result['categories']]), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
