"""Compatibility entry point for the grouped contract-incident report."""

from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.research_contract_incidents import main


if __name__ == '__main__':
    main()
