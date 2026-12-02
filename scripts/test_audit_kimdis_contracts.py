"""Offline regression tests for the standalone KIMDIS status audit."""

from __future__ import annotations

from copy import deepcopy
from datetime import date, datetime, timezone
from pathlib import Path
import sys

import pytest
import requests
from psycopg2 import sql

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src import audit_kimdis_contracts as audit


REF = "26SYMV019409834"
NEW_REF = "26SYMV019696198"


def item(**overrides):
    result = {
        "referenceNumber": REF, "cancelled": False,
        "cancellationDate": None, "cancellationType": None, "cancellationReason": None,
        "prevReferenceNo": None, "nextRefNo": None, "nextModified": None, "nextExtended": None,
        "contractSignedDate": "2026-07-09", "startDate": "2026-07-09", "endDate": "2026-12-31",
        "noEndDate": False, "contractDuration": 6,
        "contractDurationUnitOfMeasure": {"key": "3", "value": "Μήνες"},
        "revoked": False, "revocationStatus": None,
    }
    result.update(overrides)
    return result


def row(**overrides):
    result = {
        "id": 6871, "reference_number": REF,
        "submission_at": datetime(2026, 7, 9, 9, 42, tzinfo=timezone.utc),
        "updated_at": datetime(2026, 10, 13, 11, 47, tzinfo=timezone.utc),
        "title": "Πρωτότυπος τίτλος", "budget": 30000,
        **audit.source_values(item(), REF),
    }
    result.update(overrides)
    return result


def test_real_cancellation_regression_maps_date_reason_and_false_to_true():
    # Values verified from the live KIMDIS response on 2026-12-02.
    after = audit.source_values(item(
        cancelled=True, cancellationDate="2026-08-31T10:38:00.325",
        cancellationType="Ακύρωση λόγω λανθασμένης καταχώρησης", cancellationReason="λάθος αρχείο",
    ), REF)
    changes = audit.changes_between(row(), after)
    assert changes == {
        "cancelled": True, "cancellation_date": date(2026, 8, 31),
        "cancellation_type": "Ακύρωση λόγω λανθασμένης καταχώρησης", "cancellation_reason": "λάθος αρχείο",
    }
    assert "όχι → ναι" in audit.change_text(row(), changes)


def test_modification_and_extension_keep_both_chain_directions_and_dates():
    modified = audit.source_values(item(nextRefNo=NEW_REF, nextModified=True, nextExtended=True,
                                        endDate="2027-01-31", contractDuration=7), REF)
    assert audit.changes_between(row(), modified) == {
        "next_ref_no": NEW_REF, "next_modified": True, "next_extended": True,
        "end_date": date(2027, 1, 31), "contract_duration": 7,
    }
    successor = audit.source_values(item(referenceNumber=NEW_REF, prevReferenceNo=REF), NEW_REF)
    assert successor["prev_reference_no"] == REF


@pytest.mark.parametrize("missing", [field.api for field in audit.FIELDS])
def test_missing_source_field_never_means_clear_database_value(missing):
    source = item()
    del source[missing]
    with pytest.raises(audit.AuditError, match="Ελλιπής"):
        audit.source_values(source, REF)


@pytest.mark.parametrize("overrides", [
    {"cancelled": "false"}, {"cancelled": None}, {"nextModified": 1},
    {"cancellationDate": "2026-02-31"}, {"endDate": "not a date"},
    {"nextRefNo": "bad ref"}, {"nextRefNo": REF},
    {"contractDuration": -1}, {"contractDurationUnitOfMeasure": {"key": "3"}},
    {"referenceNumber": NEW_REF}, {"revoked": True}, {"revocationStatus": "REVOKED"},
])
def test_invalid_or_unrepresentable_source_is_not_applied(overrides):
    with pytest.raises(audit.AuditError):
        audit.source_values(item(**overrides), REF)


def test_unpadded_date_and_nullable_flags_do_not_generate_false_differences():
    assert audit.parse_date("2026-8-3T10:38:00.325") == date(2026, 8, 3)
    before = row(next_modified=False, next_extended=False)
    assert audit.changes_between(before, audit.source_values(item(), REF)) == {}


@pytest.mark.parametrize("before,after", [
    (row(cancelled=True), audit.source_values(item(), REF)),
    (row(next_ref_no=NEW_REF), audit.source_values(item(), REF)),
    (row(next_modified=True), audit.source_values(item(), REF)),
])
def test_known_cancellation_or_successor_is_not_silently_removed(before, after):
    with pytest.raises(audit.AuditError):
        audit.check_status_reversal(before, after)


class Response:
    def __init__(self, status=200, payload=None, headers=None):
        self.status_code, self.payload = status, payload
        self.headers = headers or {}
        self.ok = 200 <= status < 300

    def json(self):
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload


class Session:
    def __init__(self, responses):
        self.responses, self.calls = list(responses), []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    def close(self):
        pass


def page(*items, pages=1, number=0):
    return Response(payload={"content": list(items), "totalPages": pages, "number": number})


def client(responses, **kwargs):
    session = Session(responses)
    waits = []
    return audit.KimdisClient(session=session, interval=0, sleep=waits.append,
                             clock=lambda: 0, report=lambda message: None, **kwargs), session, waits


@pytest.mark.parametrize("year", [2024, 2026, 2027])
@pytest.mark.parametrize("submission", ["january", "missing", "wrong_year"])
def test_exact_adam_lookup_is_independent_of_submission_date_and_year(year, submission):
    reference = f"{year % 100:02d}SYMV019409834"
    source = item(referenceNumber=reference, contractSignedDate=f"{year}-01-10")
    stored = {"reference_number": reference}
    if submission != "missing":
        stored["submission_at"] = datetime(year if submission == "january" else year + 1,
                                           1, 10, tzinfo=timezone.utc)
    api, session, _ = client([page(source)])
    found, provenance = api.fetch(stored)
    assert found == source
    assert len(session.calls) == 1
    url, options = session.calls[0]
    assert url == audit.API_URL
    assert options["params"] == {"page": 0}
    assert options["json"] == {"referenceNumber": reference}
    assert provenance == {"method": "POST", "url": audit.API_URL,
                          "searches": [{"referenceNumber": reference}]}


@pytest.mark.parametrize("reference", [None, "", "bad ref", "26SYMV019409834 ", 26409834])
def test_invalid_stored_adam_is_rejected_before_request(reference):
    api, session, _ = client([])
    with pytest.raises(audit.AuditError, match="Μη έγκυρο ΑΔΑΜ"):
        api.fetch(row(reference_number=reference))
    assert session.calls == []


@pytest.mark.parametrize("response", [page(pages=0), page()])
def test_empty_exact_adam_search_is_an_error_without_date_window_fallback(response):
    api, session, _ = client([response])
    with pytest.raises(audit.AuditError, match="δεν βρέθηκε στο API"):
        api.fetch(row())
    assert len(session.calls) == 1
    assert session.calls[0][1]["json"] == {"referenceNumber": REF}


def test_exact_adam_pagination_keeps_the_same_reference_only_request():
    api, session, _ = client([page(pages=2), page(item(), pages=2, number=1)])
    assert api.fetch(row())[0]["referenceNumber"] == REF
    assert [options["params"] for _, options in session.calls] == [{"page": 0}, {"page": 1}]
    assert all(options["json"] == {"referenceNumber": REF} for _, options in session.calls)


def test_duplicate_adam_across_pages_is_rejected():
    api, _, _ = client([page(item(), pages=2), page(item(), pages=2, number=1)])
    with pytest.raises(audit.AuditError, match="περισσότερες από μία εγγραφές"):
        api.fetch(row())


def test_rate_limit_retry_after_is_honoured():
    api, session, waits = client([Response(429, {}, {"Retry-After": "61"}), page(item())], retries=1)
    assert api.fetch(row())[0]["referenceNumber"] == REF
    assert 61 in waits
    assert len(session.calls) == 2
    assert audit.retry_after_seconds("Wed, 02 Dec 2026 10:01:00 GMT", datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)) == 60


@pytest.mark.parametrize("response", [Response(503, {}), requests.Timeout()])
def test_transient_errors_have_bounded_retries(response):
    api, session, waits = client([response, response], retries=1)
    with pytest.raises(audit.AuditError, match="εξαντλήθηκαν"):
        api.fetch(row())
    assert len(session.calls) == 2
    assert 5 in waits


@pytest.mark.parametrize("response", [
    Response(404, {"error": "Unknown route"}),
    Response(200, {"content": "not a list"}),
    Response(200, ValueError("bad JSON")),
    page(item(referenceNumber=NEW_REF)), page(item(), item()), page(item(), pages=999),
    page(item(), number=1), page(item(), pages=0),
])
def test_unexpected_api_reply_is_not_mistaken_for_authoritative_data(response):
    api, _, _ = client([response])
    with pytest.raises(audit.AuditError):
        api.fetch(row())


def test_documented_empty_404_leaves_the_contract_unverified():
    api, session, _ = client([
        Response(404, {"message": "No contracts found for the given criteria", "status": 404}),
    ])
    with pytest.raises(audit.AuditError, match="δεν βρέθηκε στο API"):
        api.fetch(row())
    assert len(session.calls) == 1


class Cursor:
    def __init__(self, connection):
        self.connection = connection
        self.result = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, statement, params=None):
        connection = self.connection
        connection.calls.append((statement, params))
        if isinstance(statement, sql.Composed):
            assert connection.journal_events[-1] == "before_update"
            assert tuple(params[-3:]) == (connection.state["id"], REF, connection.state["updated_at"])
            for key, value in zip(connection.expected_changes, params):
                connection.state[key] = value
            self.result = deepcopy(connection.state)
            if connection.bad_returning:
                self.result["cancelled"] = False
        elif "FOR UPDATE" in statement:
            self.result = deepcopy(connection.state)
        elif "WHERE id" in statement:
            self.result = deepcopy(connection.state)

    def fetchone(self):
        return self.result

    def fetchall(self):
        return [deepcopy(self.connection.state)]


class Connection:
    def __init__(self, before, expected_changes=None, bad_returning=False):
        self.state = deepcopy(before)
        self.original = deepcopy(before)
        self.expected_changes = expected_changes or {}
        self.calls, self.journal_events = [], []
        self.commits, self.rollbacks = 0, 0
        self.bad_returning = bad_returning

    def cursor(self, **kwargs):
        return Cursor(self)

    def commit(self):
        self.commits += 1
        self.original = deepcopy(self.state)

    def rollback(self):
        self.rollbacks += 1
        self.state = deepcopy(self.original)


class Journal:
    def __init__(self, connection):
        self.connection = connection
        self.records, self.summaries = [], []

    def event(self, event, **kwargs):
        self.connection.journal_events.append(event)
        self.records.append((event, kwargs))

    def source(self, *args):
        return "saved-source.json"

    def summary(self, counts):
        self.summaries.append(dict(counts))


def test_each_update_is_backed_up_guarded_committed_and_freshly_verified():
    before = row()
    after = audit.source_values(item(cancelled=True, cancellationDate="2026-08-31"), REF)
    changes = audit.changes_between(before, after)
    conn = Connection(before, changes)
    journal = Journal(conn)
    assert audit.ContractStore(conn, dry_run=False).apply(before, after, journal, "source.json") == changes
    assert conn.commits == 1
    assert conn.journal_events == ["before_update", "committed", "verified"]
    assert journal.records[0][1]["before"] == before
    assert conn.state["cancelled"] is True
    assert conn.state["title"] == before["title"] and conn.state["budget"] == before["budget"]


def test_dry_run_does_not_issue_update_lock_or_commit():
    before = row()
    after = audit.source_values(item(cancelled=True), REF)
    conn = Connection(before)
    audit.ContractStore(conn, dry_run=True).apply(before, after, Journal(conn), "source.json")
    assert not any(isinstance(statement, sql.Composed) or "FOR UPDATE" in statement for statement, _ in conn.calls)
    assert conn.commits == 0
    assert conn.state == before
    assert conn.journal_events == ["would_update"]


def test_concurrent_database_change_is_not_overwritten():
    before = row()
    conn = Connection(row(updated_at=datetime(2026, 12, 2, tzinfo=timezone.utc)))
    with pytest.raises(audit.AuditError, match="άλλαξε"):
        audit.ContractStore(conn, dry_run=False).apply(before, audit.source_values(item(cancelled=True), REF), Journal(conn), "source.json")
    assert conn.commits == 0
    assert not any(isinstance(statement, sql.Composed) for statement, _ in conn.calls)


def test_failed_returning_verification_rolls_back():
    before = row()
    after = audit.source_values(item(cancelled=True), REF)
    conn = Connection(before, audit.changes_between(before, after), bad_returning=True)
    with pytest.raises(audit.AuditError, match="rollback"):
        audit.ContractStore(conn, dry_run=False).apply(before, after, Journal(conn), "source.json")
    assert conn.commits == 0 and conn.state == before


def test_backup_failure_prevents_database_update():
    conn = Connection(row())
    journal = Journal(conn)
    def fail(*args, **kwargs):
        raise OSError("disk full")
    journal.event = fail
    with pytest.raises(OSError):
        audit.ContractStore(conn, dry_run=False).apply(row(), audit.source_values(item(cancelled=True), REF), journal, "source.json")
    assert conn.commits == 0 and conn.state == row()


def test_no_difference_does_not_write_or_touch_updated_at():
    conn = Connection(row())
    assert audit.ContractStore(conn, dry_run=False).apply(row(), audit.source_values(item(), REF), Journal(conn), "source.json") == {}
    assert not any(isinstance(statement, sql.Composed) for statement, _ in conn.calls)
    assert conn.commits == 0 and conn.state["updated_at"] == row()["updated_at"]


def test_selection_includes_cancelled_superseded_and_all_2026_dates():
    conn = Connection(row(cancelled=True, next_ref_no=NEW_REF))
    rows = audit.ContractStore(conn, dry_run=True).load(2026)
    query, params = conn.calls[-1]
    assert rows[0]["cancelled"] is True and rows[0]["next_ref_no"] == NEW_REF
    assert "cancelled" not in query and "next_ref_no" not in query
    assert params[0] == "26SYMV%" and params[1:3] == [date(2026, 1, 1), date(2027, 1, 1)]
    assert " OR " in query


def test_default_cli_writes_and_dry_run_is_explicit():
    assert audit.arguments([]).dry_run is False
    assert audit.arguments([]).year == 2026
    assert audit.arguments(["--dry-run"]).dry_run is True


class Progress:
    def __init__(self, **kwargs):
        self.updates = 0

    def update(self, n):
        self.updates += n

    def set_postfix(self, **kwargs):
        pass

    def close(self):
        pass


def test_audit_continues_after_one_unverifiable_contract_and_commits_next():
    before = row()
    after = audit.source_values(item(cancelled=True), REF)
    conn = Connection(before, audit.changes_between(before, after))
    store = audit.ContractStore(conn, dry_run=False)
    api, _, _ = client([page(item(nextRefNo="invalid")), page(item(cancelled=True))])
    counts = audit.audit_rows([row(), row()], store, api, Journal(conn), progress_factory=Progress)
    assert counts["checked"] == 2 and counts["errors"] == 1 and counts["updated"] == 1
    assert conn.commits == 1


def test_source_provenance_and_durable_before_image_are_saved(tmp_path):
    journal = audit.Journal(tmp_path / "run")
    try:
        source = journal.source(REF, {"method": "POST"}, item())
        journal.event("before_update", reference=REF, before=row())
        journal.summary({"checked": 1})
    finally:
        journal.close()
    assert Path(source).exists()
    assert '"before_update"' in (tmp_path / "run/events.jsonl").read_text()
    assert (tmp_path / "run/summary.json").exists()


def test_unchanged_record_is_also_rechecked_for_concurrent_database_changes():
    before = row()
    conn = Connection(row(cancelled=True))
    with pytest.raises(audit.AuditError, match="άλλαξε"):
        audit.ContractStore(conn, dry_run=True).apply(before, audit.source_values(item(), REF), Journal(conn), "source.json")
    assert conn.commits == 0


def test_interrupt_keeps_prior_commit_and_does_not_count_unfinished_contract():
    before = row()
    after = audit.source_values(item(cancelled=True), REF)
    conn = Connection(before, audit.changes_between(before, after))
    store = audit.ContractStore(conn, dry_run=False)
    api, _, _ = client([page(item(cancelled=True)), KeyboardInterrupt()])
    # Session raises only RequestException objects; raise the interruption here.
    real_fetch = api.fetch
    calls = []
    def fetch_once_then_interrupt(row):
        calls.append(row)
        if len(calls) > 1:
            raise KeyboardInterrupt
        return real_fetch(row)
    api.fetch = fetch_once_then_interrupt
    counts = audit.audit_rows([row(), row()], store, api, Journal(conn), progress_factory=Progress)
    assert conn.commits == 1 and conn.state["cancelled"] is True
    assert counts["checked"] == 1 and counts["unchecked"] == 1
    assert counts["updated"] == 1 and counts["interrupted"] is True
