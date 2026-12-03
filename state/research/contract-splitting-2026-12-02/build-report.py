"""Render the four requested tables of grouped direct-award contracts."""

import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from scripts.research_contract_incidents import frontend_data, render_html, write_json


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, help='results.json from research_contract_incidents.py')
    parser.add_argument('--output', type=Path, default=Path(__file__).with_name('contract-splitting-2026.html'))
    parser.add_argument('--frontend-output', type=Path, help='Export the four tables for the annual report')
    args = parser.parse_args()
    sources = list((ROOT / 'exports/contract-incidents-2026').glob('*/results.json'))
    source = args.source or (max(sources, key=lambda p: p.stat().st_mtime) if sources else None)
    if source is None:
        parser.error('Δεν βρέθηκε αποτέλεσμα ανάλυσης. Δώσε το results.json με --source.')
    data = json.loads(source.read_text())
    args.output.write_text(render_html(data))
    if args.frontend_output:
        args.frontend_output.parent.mkdir(parents=True, exist_ok=True)
        write_json(args.frontend_output, frontend_data(data))
    print(json.dumps({'source': str(source), 'output': str(args.output.resolve()),
                      'incidents': data['counts']['incident_rows'],
                      'contracts': data['counts']['matched_contracts']}, ensure_ascii=False))


if __name__ == '__main__':
    main()
