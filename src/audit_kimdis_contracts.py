"""Recheck stored contracts against KIMDIS and immediately repair status metadata.

Run from the repository root:
    .fireprotection/bin/python src/audit_kimdis_contracts.py
    .fireprotection/bin/python src/audit_kimdis_contracts.py --dry-run

The default writes changes, one committed transaction per contract. It checks every
stored contract in the selected year by ADAM, signing date or submission date,
including cancelled/superseded records. Only the explicit fields in FIELDS are
updated; amounts, beneficiaries,
classifications, source files and collection checkpoints are untouched. No new
contracts or schema objects are created. No PDF requests are made.

The public source is POST /khmdhs-opendata/contract with only the exact ADAM in
referenceNumber. No date filters or 180-day windows are needed for this lookup.

Each run keeps API responses, before-images and a durable event log under the
ignored exports/ directory. Ctrl-C preserves already committed changes. Rerunning
checks the source again; it does not skip contracts based on an old checkpoint.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo

import psycopg2
import psycopg2.extras
from psycopg2 import sql
import requests
from dotenv import dotenv_values
from tqdm import tqdm

ROOT = Path(__file__).resolve().parents[1]
API_URL = "https://cerpp.eprocurement.gov.gr/khmdhs-opendata/contract"
TZ = ZoneInfo("Europe/Athens")
ADAM = re.compile(r"\d{2}SYMV\d{9}\Z")
AUDIT_LOCK = 2026120201


class AuditError(Exception):
    """A contract cannot safely be verified or updated."""


class FatalApiError(AuditError):
    """A request/configuration problem should stop the entire run."""


@dataclass(frozen=True)
class Field:
    api: str
    column: str
    kind: str
    label: str


FIELDS = (
    Field("cancelled", "cancelled", "bool", "Ακυρωμένη"),
    Field("cancellationDate", "cancellation_date", "date", "Ημερομηνία ακύρωσης"),
    Field("cancellationType", "cancellation_type", "text", "Τύπος ακύρωσης"),
    Field("cancellationReason", "cancellation_reason", "text", "Αιτιολογία ακύρωσης"),
    Field("prevReferenceNo", "prev_reference_no", "ref", "Προηγούμενο ΑΔΑΜ"),
    Field("nextRefNo", "next_ref_no", "ref", "Επόμενο ΑΔΑΜ"),
    Field("nextModified", "next_modified", "bool", "Επόμενη έκδοση: τροποποίηση"),
    Field("nextExtended", "next_extended", "bool", "Επόμενη έκδοση: παράταση"),
    Field("contractSignedDate", "contract_signed_date", "date", "Υπογραφή"),
    Field("startDate", "start_date", "date", "Έναρξη"),
    Field("endDate", "end_date", "date", "Λήξη"),
    Field("noEndDate", "no_end_date", "bool", "Χωρίς ημερομηνία λήξης"),
    Field("contractDuration", "contract_duration", "integer", "Διάρκεια"),
    Field("contractDurationUnitOfMeasure", "contract_duration_unit_of_measure", "unit", "Μονάδα διάρκειας"),
)
FIELD_BY_COLUMN = {field.column: field for field in FIELDS}


def json_default(value: Any) -> str:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def clean_error(error: Exception, secret: str = "") -> str:
    message = str(error)
    if secret:
        message = message.replace(secret, "[DATABASE_URL]")
    return re.sub(r"postgres(?:ql)?://\S+", "[DATABASE_URL]", message)[:700]


def parse_date(value: Any) -> date | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise AuditError(f"Μη έγκυρη ημερομηνία API: {value!r}")
    # KIMDIS accepts both padded and unpadded month/day, optionally with a time.
    match = re.fullmatch(r"(\d{4})-(\d{1,2})-(\d{1,2})(?:T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?)?", value.strip())
    if not match:
        raise AuditError(f"Μη έγκυρη ημερομηνία API: {value!r}")
    try:
        return date(*(int(part) for part in match.groups()))
    except ValueError as error:
        raise AuditError(f"Μη έγκυρη ημερομηνία API: {value!r}") from error


def normalize(field: Field, value: Any) -> Any:
    if field.kind == "bool":
        if value is not None and type(value) is not bool:
            raise AuditError(f"Το {field.api} δεν είναι boolean")
        if field.column == "cancelled" and value is None:
            raise AuditError("Το API δεν έδωσε σαφή τιμή cancelled")
        return value
    if field.kind == "date":
        return parse_date(value)
    if field.kind == "unit":
        if isinstance(value, dict):
            if "value" not in value:
                raise AuditError("Η μονάδα διάρκειας δεν περιέχει value")
            value = value["value"]
    if value is None:
        return None
    if field.kind == "integer":
        if type(value) is int and value >= 0:
            return value
        if isinstance(value, str) and value.isdigit():
            return int(value)
        raise AuditError(f"Το {field.api} δεν είναι μη αρνητικός ακέραιος")
    if not isinstance(value, str):
        raise AuditError(f"Το {field.api} δεν είναι κείμενο")
    value = value.strip() or None
    if field.kind == "ref" and value is not None:
        value = value.upper()
        if not ADAM.fullmatch(value):
            raise AuditError(f"Μη έγκυρη αναφορά έκδοσης στο {field.api}: {value!r}")
    return value


def source_values(item: dict[str, Any], reference: str) -> dict[str, Any]:
    if item.get("referenceNumber") != reference:
        raise AuditError("Το ΑΔΑΜ της απάντησης δεν συμφωνεί με το ζητούμενο")
    missing = [field.api for field in FIELDS if field.api not in item]
    if missing:
        raise AuditError("Ελλιπής απάντηση API, λείπουν: " + ", ".join(missing))
    if item.get("revoked") is True or item.get("revocationStatus") == "REVOKED":
        raise AuditError("Το API αναφέρει απόκρυψη/απόσυρση πράξης. Χρειάζεται χωριστός έλεγχος· δεν εξομοιώνεται με ακύρωση.")
    values = {field.column: normalize(field, item[field.api]) for field in FIELDS}
    if reference in (values["prev_reference_no"], values["next_ref_no"]):
        raise AuditError("Το API συνδέει τη σύμβαση με τον εαυτό της")
    return values


def changes_between(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    changes = {}
    for column, value in after.items():
        old = before[column]
        # In these nullable flags, NULL and FALSE both mean no asserted flag.
        if FIELD_BY_COLUMN[column].kind == "bool" and column != "cancelled":
            if bool(old) == bool(value):
                continue
        if old != value:
            changes[column] = value
    return changes


def check_status_reversal(before: dict[str, Any], after: dict[str, Any]) -> None:
    # OpenData can lag the source by 24h. Do not silently reactivate a known
    # cancellation or erase a known successor based on a possibly lagging reply.
    if before["cancelled"] is True and after["cancelled"] is not True:
        raise AuditError("Το API αναιρεί ήδη καταγεγραμμένη ακύρωση· απαιτείται έλεγχος πριν από επανενεργοποίηση")
    if before["next_ref_no"] and not after["next_ref_no"]:
        raise AuditError("Το API δεν επιστρέφει το ήδη καταγεγραμμένο επόμενο ΑΔΑΜ· δεν διαγράφεται αυτόματα η σύνδεση")
    for column in ("next_modified", "next_extended"):
        if before[column] is True and after[column] is not True:
            raise AuditError(f"Το API αναιρεί ήδη καταγεγραμμένη ένδειξη {column}· απαιτείται έλεγχος")


def retry_after_seconds(value: str | None, now: datetime | None = None) -> float | None:
    if not value:
        return None
    try:
        seconds = float(value)
        return max(0.0, seconds) if math.isfinite(seconds) else None
    except ValueError:
        try:
            instant = parsedate_to_datetime(value)
            if instant.tzinfo is None:
                instant = instant.replace(tzinfo=timezone.utc)
            return max(0.0, (instant - (now or datetime.now(timezone.utc))).total_seconds())
        except (ValueError, TypeError, OverflowError):
            return None


class KimdisClient:
    def __init__(self, *, interval: float = 0.5, timeout: float = 45, retries: int = 4,
                 session=None, sleep=time.sleep, clock=time.monotonic,
                 report: Callable[[str], None] = tqdm.write):
        self.session = session or requests.Session()
        self.interval, self.timeout, self.retries = interval, timeout, retries
        self.sleep, self.clock, self.report = sleep, clock, report
        self.last_request: float | None = None
        self.request_count = 0

    def close(self) -> None:
        self.session.close()

    def request_page(self, body: dict[str, Any], page: int) -> dict[str, Any]:
        for attempt in range(self.retries + 1):
            if self.last_request is not None:
                self.sleep(max(0.0, self.interval - (self.clock() - self.last_request)))
            self.last_request = self.clock()
            self.request_count += 1
            response = None
            try:
                response = self.session.post(
                    API_URL, params={"page": page}, json=body,
                    headers={"Accept": "application/json", "Content-Type": "application/json"},
                    timeout=(15, self.timeout),
                )
            except requests.RequestException as error:
                failure = f"Σφάλμα σύνδεσης API ({type(error).__name__})"
            else:
                if response.status_code == 404:
                    try:
                        payload = response.json()
                    except ValueError as error:
                        raise AuditError("HTTP 404 χωρίς έγκυρη απάντηση JSON") from error
                    message = payload.get("message", payload.get("error")) if isinstance(payload, dict) else None
                    if message in {"No contracts found for the given criteria", "No data found for the given criteria"}:
                        return {"content": [], "totalPages": 0, "number": page}
                    raise AuditError("Μη αναγνωρισμένο HTTP 404· δεν θεωρείται κενό αποτέλεσμα")
                if response.status_code == 429 or 500 <= response.status_code < 600:
                    failure = f"HTTP {response.status_code} από το ΚΗΜΔΗΣ"
                elif not response.ok:
                    raise FatalApiError(f"Το API απέρριψε την κλήση με HTTP {response.status_code}")
                else:
                    try:
                        payload = response.json()
                    except ValueError as error:
                        raise AuditError("Το API δεν επέστρεψε έγκυρο JSON") from error
                    if not isinstance(payload, dict) or not isinstance(payload.get("content"), list):
                        raise AuditError("Μη αναγνωρισμένη δομή απάντησης API")
                    return payload
            if attempt == self.retries:
                raise AuditError(f"{failure}, εξαντλήθηκαν οι επαναλήψεις")
            delay = 5 * (2 ** attempt)
            if response is not None and response.status_code == 429:
                delay = retry_after_seconds(response.headers.get("Retry-After")) or max(30, delay)
            self.report(f"{body['referenceNumber']}: {failure}. Αναμονή {delay:g} δευτ.")
            self.sleep(delay)
        raise AssertionError("unreachable")

    def fetch(self, row: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        reference = row["reference_number"]
        if not isinstance(reference, str) or not ADAM.fullmatch(reference):
            raise AuditError(f"Μη έγκυρο ΑΔΑΜ στη βάση: {reference!r}")
        body = {"referenceNumber": reference}
        page, pages, matches = 0, 1, []
        while page < pages:
            payload = self.request_page(body, page)
            pages = payload.get("totalPages")
            if type(pages) is not int or not 0 <= pages <= 5:
                raise AuditError("Μη αναμενόμενη σελιδοποίηση για αναζήτηση ενός ΑΔΑΜ")
            if pages == 0 and payload["content"]:
                raise AuditError("Η απάντηση περιέχει εγγραφές αλλά δηλώνει μηδέν σελίδες")
            if payload.get("number", page) != page:
                raise AuditError("Το API επέστρεψε διαφορετική σελίδα από τη ζητούμενη")
            for item in payload["content"]:
                if not isinstance(item, dict) or item.get("referenceNumber") != reference:
                    raise AuditError("Η απάντηση API περιέχει διαφορετικό ΑΔΑΜ από το ζητούμενο")
                matches.append(item)
            page += 1
        if len(matches) > 1:
            raise AuditError("Το API επέστρεψε περισσότερες από μία εγγραφές για το ίδιο ΑΔΑΜ")
        if not matches:
            raise AuditError("Το ΑΔΑΜ δεν βρέθηκε στο API· δεν αλλάζει η βάση")
        return matches[0], {"method": "POST", "url": API_URL, "searches": [body]}


class Journal:
    def __init__(self, directory: Path):
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=False)
        (self.directory / "sources").mkdir()
        self.handle = (directory / "events.jsonl").open("a", encoding="utf-8")

    def event(self, event: str, **values: Any) -> None:
        self.handle.write(json.dumps({"at": datetime.now(timezone.utc), "event": event, **values},
                                     ensure_ascii=False, default=json_default) + "\n")
        self.handle.flush()
        os.fsync(self.handle.fileno())

    def source(self, reference: str, request: dict[str, Any], item: dict[str, Any]) -> str:
        path = self.directory / "sources" / f"{reference}.json"
        with path.open("w", encoding="utf-8") as handle:
            json.dump({"fetched_at": datetime.now(timezone.utc), "request": request, "contract": item},
                      handle, ensure_ascii=False, indent=2, default=json_default)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        return str(path)

    def summary(self, values: dict[str, Any]) -> None:
        temporary = self.directory / "summary.json.tmp"
        temporary.write_text(json.dumps(values, ensure_ascii=False, indent=2, default=json_default) + "\n")
        temporary.replace(self.directory / "summary.json")

    def close(self) -> None:
        self.handle.close()


class ContractStore:
    def __init__(self, connection, *, dry_run: bool):
        self.connection, self.dry_run = connection, dry_run

    def load(self, year: int, references: list[str] | None = None) -> list[dict[str, Any]]:
        start, end = date(year, 1, 1), date(year + 1, 1, 1)
        with self.connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute("SET LOCAL statement_timeout = '30s'")
            query = """SELECT p.* FROM public.procurement p
                       WHERE (p.reference_number LIKE %s
                          OR (p.contract_signed_date >= %s AND p.contract_signed_date < %s)
                          OR (p.submission_at >= %s AND p.submission_at < %s))"""
            params: list[Any] = [f"{year % 100:02d}SYMV%", start, end,
                                 datetime(year, 1, 1, tzinfo=timezone.utc),
                                 datetime(year + 1, 1, 1, tzinfo=timezone.utc)]
            if references:
                query += " AND p.reference_number = ANY(%s)"
                params.append(references)
            query += " ORDER BY p.reference_number, p.id"
            cursor.execute(query, params)
            rows = [dict(row) for row in cursor.fetchall()]
        self.connection.rollback()
        if references:
            missing = set(references) - {row["reference_number"] for row in rows}
            if missing:
                raise AuditError("ΑΔΑΜ εκτός του επιλεγμένου έτους ή μη αποθηκευμένα: " + ", ".join(sorted(missing)))
        identities = [row["reference_number"] for row in rows]
        if len(identities) != len(set(identities)):
            raise AuditError("Υπάρχουν διπλά ΑΔΑΜ στη βάση· ο έλεγχος σταματά πριν από ενημερώσεις")
        return rows

    def apply(self, before: dict[str, Any], values: dict[str, Any], journal: Journal, source: str) -> dict[str, Any]:
        try:
            with self.connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
                cursor.execute("SET LOCAL statement_timeout = '30s'")
                cursor.execute("SET LOCAL lock_timeout = '5s'")
                query = "SELECT * FROM public.procurement WHERE id = %s AND reference_number = %s"
                if not self.dry_run:
                    query += " FOR UPDATE"
                cursor.execute(query,
                               (before["id"], before["reference_number"]))
                current = cursor.fetchone()
                if current is None or current["updated_at"] != before["updated_at"] or any(current[field.column] != before[field.column] for field in FIELDS):
                    raise AuditError("Η εγγραφή άλλαξε μετά την αρχική ανάγνωση· δεν αντικαθίσταται")
                changes = changes_between(before, values)
                if changes:
                    check_status_reversal(before, values)
                    if self.dry_run:
                        journal.event("would_update", reference=before["reference_number"],
                                      before={key: before[key] for key in changes}, after=changes, source=source)
                    else:
                        # Durable full before-image must exist before any UPDATE.
                        journal.event("before_update", reference=before["reference_number"], before=dict(current), after=changes, source=source)
                        assignments = sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(column)) for column in changes)
                        statement = sql.SQL("UPDATE public.procurement SET {}, updated_at = NOW() WHERE id = %s AND reference_number = %s AND updated_at IS NOT DISTINCT FROM %s RETURNING *").format(assignments)
                        cursor.execute(statement, [*changes.values(), before["id"], before["reference_number"], before["updated_at"]])
                        updated = cursor.fetchone()
                        if updated is None or any(updated[key] != value for key, value in changes.items()):
                            raise AuditError("Απέτυχε η επαλήθευση της ενημέρωσης· γίνεται rollback")
            if self.dry_run or not changes:
                self.connection.rollback()
                return changes
            self.connection.commit()
        except BaseException:
            self.connection.rollback()
            raise
        journal.event("committed", reference=before["reference_number"], after=changes, source=source)
        with self.connection.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:
            cursor.execute("SELECT * FROM public.procurement WHERE id = %s AND reference_number = %s",
                           (before["id"], before["reference_number"]))
            verified = cursor.fetchone()
        self.connection.rollback()
        if verified is None or any(verified[key] != value for key, value in changes.items()):
            raise AuditError("Η συναλλαγή έγινε commit αλλά ο νέος έλεγχος διαφέρει· δείτε το journal")
        journal.event("verified", reference=before["reference_number"], after=changes)
        return changes


def change_text(before: dict[str, Any], changes: dict[str, Any]) -> str:
    def display(value: Any) -> str:
        if value is True:
            return "ναι"
        if value is False:
            return "όχι"
        return "—" if value is None else str(value).replace("\n", " ")
    return "; ".join(f"{FIELD_BY_COLUMN[key].label}: {display(before[key])} → {display(value)}" for key, value in changes.items())


def audit_rows(rows, store, client, journal, *, max_consecutive_errors=5, progress_factory=tqdm):
    counts = {"total": len(rows), "checked": 0, "unchanged": 0, "updated": 0, "would_update": 0, "errors": 0}
    consecutive = 0
    progress = progress_factory(total=len(rows), desc="Έλεγχος ΚΗΜΔΗΣ", unit="σύμβ.", dynamic_ncols=True)
    try:
        for row in rows:
            reference = row["reference_number"]
            completed = False
            try:
                item, request = client.fetch(row)
                source = journal.source(reference, request, item)
                values = source_values(item, reference)
                changes = store.apply(row, values, journal, source)
                if changes:
                    key = "would_update" if store.dry_run else "updated"
                    counts[key] += 1
                    label = "ΔΙΑΦΟΡΑ — ΧΩΡΙΣ ΕΓΓΡΑΦΗ" if store.dry_run else "ΕΝΗΜΕΡΩΘΗΚΕ"
                    tqdm.write(f"[{label}] {reference}: {change_text(row, changes)}")
                else:
                    counts["unchanged"] += 1
                    journal.event("unchanged", reference=reference, source=source)
                consecutive = 0
                completed = True
            except (AuditError, psycopg2.Error) as error:
                store.connection.rollback()
                counts["errors"] += 1
                consecutive += 1
                message = clean_error(error)
                journal.event("error", reference=reference, error=message)
                tqdm.write(f"[ΔΕΝ ΕΛΕΓΧΘΗΚΕ ΠΛΗΡΩΣ] {reference}: {message}")
                completed = True
                if isinstance(error, FatalApiError) or consecutive >= max_consecutive_errors:
                    counts["stop_reason"] = "Ο έλεγχος σταμάτησε μετά από σφάλματα· δεν θεωρείται πλήρης"
                    break
            finally:
                if completed:
                    counts["checked"] += 1
                    progress.update(1)
                progress.set_postfix(διορθώσεις=counts["updated"], διαφορές=counts["would_update"], σφάλματα=counts["errors"], refresh=False)
                journal.summary(counts)
    except KeyboardInterrupt:
        counts["interrupted"] = True
        journal.event("interrupted", counts=counts)
    finally:
        progress.close()
        counts["unchecked"] = counts["total"] - counts["checked"]
        journal.summary(counts)
    return counts


def arguments(argv=None):
    parser = argparse.ArgumentParser(description="Αναδρομικός έλεγχος και άμεση διόρθωση κατάστασης/εκδόσεων συμβάσεων ΚΗΜΔΗΣ. Η προεπιλογή ενημερώνει τη βάση.")
    parser.add_argument("--year", type=int, default=2026, help="Έτος ελέγχου (προεπιλογή: 2026)")
    parser.add_argument("--dry-run", action="store_true", help="Έλεγχος και εκτύπωση διαφορών χωρίς καμία εγγραφή στη βάση")
    parser.add_argument("--reference-number", action="append", dest="references", help="Μόνο αυτό το αποθηκευμένο ΑΔΑΜ (μπορεί να δοθεί πολλές φορές)")
    parser.add_argument("--request-interval", type=float, default=0.5, help="Ελάχιστα δευτερόλεπτα μεταξύ API κλήσεων (>=0.2, προεπιλογή: 0.5)")
    parser.add_argument("--timeout", type=float, default=45, help="Χρονικό όριο ανά API απάντηση σε δευτερόλεπτα")
    parser.add_argument("--retries", type=int, default=4, help="Επαναλήψεις για 429, 5xx και σφάλματα σύνδεσης")
    parser.add_argument("--output-dir", type=Path, help="Νέος φάκελος αρχείων ελέγχου (προεπιλογή: exports/kimdis-audit-ΕΤΟΣ/χρόνος-pid)")
    args = parser.parse_args(argv)
    if not 2016 <= args.year <= 2098:
        parser.error("Το έτος πρέπει να είναι μεταξύ 2016 και 2098")
    if not math.isfinite(args.request_interval) or args.request_interval < 0.2:
        parser.error("Το --request-interval πρέπει να είναι τουλάχιστον 0.2")
    if not math.isfinite(args.timeout) or args.timeout <= 0 or args.retries < 0:
        parser.error("Μη έγκυρο timeout ή πλήθος επαναλήψεων")
    if args.references:
        args.references = list(dict.fromkeys(value.strip().upper() for value in args.references))
        if any(not ADAM.fullmatch(value) for value in args.references):
            parser.error("Μη έγκυρο ΑΔΑΜ σύμβασης")
    return args


def main(argv=None) -> int:
    args = arguments(argv)
    settings = dotenv_values(ROOT / ".env")
    database_url = (settings.get("DATABASE_URL") or os.environ.get("DATABASE_URL") or "").strip()
    if not database_url:
        print("Δεν βρέθηκε DATABASE_URL στο τοπικό .env.", file=sys.stderr)
        return 1
    stamp = datetime.now(TZ).strftime("%Y%m%dT%H%M%S%f")
    output = args.output_dir or ROOT / "exports" / f"kimdis-audit-{args.year}" / f"{stamp}-{os.getpid()}"
    connection = client = journal = None
    try:
        connection = psycopg2.connect(database_url, connect_timeout=20, application_name="firewatch_kimdis_status_audit")
        connection.set_session(readonly=args.dry_run)
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(%s)", (AUDIT_LOCK,))
            if not cursor.fetchone()[0]:
                raise AuditError("Τρέχει ήδη άλλος έλεγχος ΚΗΜΔΗΣ σε αυτή τη βάση")
        connection.rollback()
        store = ContractStore(connection, dry_run=args.dry_run)
        rows = store.load(args.year, args.references)
        journal = Journal(output)
        journal.event("started", year=args.year, dry_run=args.dry_run, total=len(rows),
                      scope="ADAM year OR signing year OR submission year; all statuses and versions",
                      fields=[field.column for field in FIELDS])
        tqdm.write(f"Συμβάσεις προς έλεγχο: {len(rows)} · Έτος: {args.year}")
        tqdm.write("Λειτουργία: μόνο έλεγχος, χωρίς εγγραφές." if args.dry_run else "Λειτουργία: άμεση ενημέρωση βάσης, ξεχωριστό commit ανά σύμβαση.")
        tqdm.write(f"Αρχείο ελέγχου και προηγούμενες τιμές: {output}")
        client = KimdisClient(interval=args.request_interval, timeout=args.timeout, retries=args.retries)
        counts = audit_rows(rows, store, client, journal)
        counts["api_requests"] = client.request_count
        journal.event("finished", counts=counts)
        journal.summary(counts)
        tqdm.write(f"Ολοκληρώθηκαν: {counts['checked']}/{counts['total']} · Διορθώθηκαν: {counts['updated']} · Διαφορές dry-run: {counts['would_update']} · Ίδιες: {counts['unchanged']} · Σφάλματα: {counts['errors']} · Χωρίς έλεγχο: {counts['unchecked']}")
        if counts.get("interrupted"):
            tqdm.write("Ο έλεγχος διακόπηκε. Οι προηγούμενες ολοκληρωμένες διορθώσεις διατηρούνται.")
            return 130
        return 1 if counts["errors"] or counts["unchecked"] else 0
    except KeyboardInterrupt:
        print("Ο έλεγχος διακόπηκε.", file=sys.stderr)
        return 130
    except (AuditError, psycopg2.Error, OSError) as error:
        print(f"Ο έλεγχος σταμάτησε: {clean_error(error, database_url)}", file=sys.stderr)
        return 1
    finally:
        if client is not None:
            client.close()
        if connection is not None:
            connection.close()  # Releases the session-level advisory lock.
        if journal is not None:
            journal.close()


if __name__ == "__main__":
    raise SystemExit(main())
