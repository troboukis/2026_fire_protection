"""Render the current research JSON using the existing standalone HTML layout."""

import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from scripts.research_contract_splitting import html_report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, help='Final results.json from research_contract_splitting.py')
    parser.add_argument('--output', type=Path, default=Path(__file__).with_name('contract-splitting-2026.html'))
    args = parser.parse_args()
    sources = list((ROOT / 'exports/contract-splitting-2026').glob('*/results.json'))
    source = args.source or (max(sources, key=lambda p: p.stat().st_mtime) if sources else None)
    if source is None:
        parser.error('Δεν βρέθηκε αποτέλεσμα ανάλυσης. Δώσε το results.json με --source.')
    data = json.loads(source.read_text())
    args.output.write_text(html_report(data))
    print(json.dumps({'source': str(source), 'output': str(args.output.resolve()),
                      'cases': data['counts']['qualifying_groups'],
                      'contracts': data['counts']['grouped_contracts']}, ensure_ascii=False))


if __name__ == '__main__':
    main()
