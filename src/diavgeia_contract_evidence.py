"""Contract evidence for Diavgeia decisions that are not in the database.

A decision whose subject has no relevance keyword is still imported when it is
tied to a contract already in the database by one of the references that
scripts/sync_diavgeia_contract_pdf_links.py later uses to create the link:
- its subject cites the contract's ADAM;
- its PDF cites the contract's ADAM;
- the contract's stored PDF scan cites the decision's ADA.

Decision PDFs of such candidates are read once before the import and their
contract references are kept in state/diavgeia_candidate_contract_refs.csv,
so they are rematched against the current contracts on every run.
"""

from __future__ import annotations

import csv
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

from scripts.sync_diavgeia_contract_pdf_links import contract_document, needs_pdf_read, subject_references

REPO = Path(__file__).resolve().parents[1]
CANDIDATE_REFS_CSV = REPO / "state" / "diavgeia_candidate_contract_refs.csv"
CANDIDATE_REFS_FIELDS = ["ada", "status", "references", "checked_at", "attempts"]


def read_candidate_refs(path: Path = CANDIDATE_REFS_CSV) -> dict[str, dict]:
    """Read the per-ADA PDF scan results of decisions not in the database."""
    if not path.exists():
        return {}
    with path.open(encoding="utf-8", newline="") as handle:
        return {row["ada"]: row for row in csv.DictReader(handle) if row.get("ada")}


def write_candidate_refs(cache: dict[str, dict], path: Path = CANDIDATE_REFS_CSV) -> None:
    """Write sorted rows atomically so daily diffs stay line-based."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".csv.part")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CANDIDATE_REFS_FIELDS, extrasaction="ignore")
        writer.writeheader()
        for ada in sorted(cache):
            writer.writerow({**cache[ada], "ada": ada})
    os.replace(temporary, path)


def scan_entry(references: Iterable[str], checked_at: str, attempts: int = 1) -> dict:
    return {
        "status": "read",
        "references": ";".join(sorted({ref for ref in references if ref})),
        "checked_at": checked_at,
        "attempts": str(attempts),
    }


def decision_pdf_references(cache: dict[str, dict]) -> dict[str, set[str]]:
    return {
        ada: {ref for ref in (row.get("references") or "").split(";") if ref}
        for ada, row in cache.items()
        if row.get("status") == "read"
    }


@dataclass
class ContractEvidence:
    contracts: set[str] = field(default_factory=set)
    cited_adas: set[str] = field(default_factory=set)
    decision_refs: dict[str, set[str]] = field(default_factory=dict)

    def links(self, ada: str | None, subject: object, pdf_refs: Iterable[str] | None = None) -> bool:
        """Whether the decision is tied to a contract that exists in the database."""
        if ada and ada in self.cited_adas:
            return True
        subject_refs = {ref["reference"] for ref in subject_references(subject if isinstance(subject, str) else None)}
        refs = set(pdf_refs) if pdf_refs is not None else self.decision_refs.get(ada or "", set())
        return bool((subject_refs | refs) & self.contracts)


def contract_evidence_from_rows(contract_rows: Iterable[dict], decision_refs: dict[str, set[str]]) -> ContractEvidence:
    """Use only contract scans that the link sync would still accept."""
    evidence = ContractEvidence(decision_refs=decision_refs)
    for row in contract_rows:
        evidence.contracts.add(row["reference_number"])
        scan = row.get("pdf_link_scan")
        if not scan:
            continue
        if needs_pdf_read(contract_document(row), {**scan, "status": "read"}):
            continue
        evidence.cited_adas.update(ref["reference"] for ref in scan.get("references") or [])
    return evidence


def load_contract_evidence(cur, path: Path = CANDIDATE_REFS_CSV) -> ContractEvidence:
    cur.execute(
        "SELECT id, reference_number, title, cancelled, pdf_link_scan FROM public.procurement "
        "WHERE reference_number IS NOT NULL"
    )
    columns = [column[0] for column in cur.description]
    rows = [dict(zip(columns, row)) if not isinstance(row, dict) else dict(row) for row in cur.fetchall()]
    return contract_evidence_from_rows(rows, decision_pdf_references(read_candidate_refs(path)))
