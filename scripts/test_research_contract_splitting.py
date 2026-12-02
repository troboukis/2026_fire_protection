"""Offline checks for financial filtering and version-chain double counting."""

from datetime import date
from decimal import Decimal
from pathlib import Path
import hashlib
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from scripts import research_contract_splitting as research


def contract(identifier, **changes):
    row = dict(id=identifier, reference_number=f'26SYMV{identifier:09d}', title='Καθαρισμός',
               contract_signed_date=date(2026, 6, 1), cancelled=False,
               prev_reference_no=None, next_ref_no=None, diavgeia_ada=None,
               contract_number=str(identifier), procedure_type_value='Απευθείας Ανάθεση',
               organization_key='org', municipality_key=None, region_key=None,
               canonical_owner_scope=None, organization_vat_number='123456789',
               beneficiary_vat_number='987654321', beneficiary_name='Ανάδοχος',
               amount_without_vat=Decimal('30000'), auction_ref_no=None,
               units_operator='Υπηρεσία')
    row.update(changes)
    return row


def analyse(*rows, reviews=(), identities=()):
    data = dict(meta={'snapshot_date': '2026-12-02', 'snapshot_at': '2026-12-02', 'read_only': 'on'},
                procurement=list(rows), organization=[dict(organization_key='org',
                organization_normalized_value='Φορέας', organization_value='Φορέας', authority_scope='other')],
                municipality=[], region=[], cpv=[],
                contract_amounts=[{'procurement_id': row['id']} for row in rows])
    return research.analyse(data, 2026, Decimal('20000'), Decimal('40000'), reviews, {}, identities=identities)


def test_amount_edges_are_inclusive_without_rounding_outside_amounts_into_range():
    result = analyse(contract(1, amount_without_vat=Decimal('20000')),
                     contract(2, amount_without_vat=Decimal('40000')),
                     contract(3, amount_without_vat=Decimal('19999.99')),
                     contract(4, amount_without_vat=Decimal('40000.01')))
    assert result['counts']['grouped_contracts'] == 2
    assert result['groups'][0]['total_without_vat'] == Decimal('60000')


def test_cancelled_contract_cannot_form_a_pair_with_an_active_contract():
    result = analyse(contract(1, cancelled=True), contract(2))
    assert result['groups'] == []


def test_successor_outside_selected_year_does_not_resurrect_its_predecessor():
    original = contract(1)
    later = contract(2, contract_signed_date=date(2027, 1, 1), prev_reference_no=original['reference_number'])
    assert analyse(original, later, contract(3))['groups'] == []


def test_cancelled_successor_does_not_resurrect_its_predecessor():
    original = contract(1)
    later = contract(2, prev_reference_no=original['reference_number'], cancelled=True)
    assert analyse(original, later, contract(3))['groups'] == []


def test_successor_outside_amount_band_does_not_resurrect_its_predecessor():
    original = contract(1, next_ref_no='26SYMV000000002')
    later = contract(2, amount_without_vat=Decimal('40000.01'), prev_reference_no=original['reference_number'])
    assert analyse(original, later, contract(3))['groups'] == []


def test_unknown_cancellation_status_is_not_treated_as_verified_active():
    assert analyse(contract(1, cancelled=None), contract(2))['groups'] == []


def test_equal_labels_never_merge_different_authority_vats():
    assert analyse(contract(1), contract(2, organization_vat_number='111111111'))['groups'] == []


def test_same_vat_groups_name_variants_without_requiring_identical_labels():
    result = analyse(contract(1), contract(2, beneficiary_name='Άλλη γραφή του ίδιου αναδόχου'))
    assert result['counts']['grouped_contracts'] == 2
    assert len(result['groups'][0]['contractor_names']) == 2


@pytest.mark.parametrize('bad_vat', ['12345678', '123456789 | 987654321', 'XXXXXXXXX'])
def test_missing_or_multiple_contractor_identities_are_not_guessed_or_split(bad_vat):
    result = analyse(contract(1, beneficiary_vat_number=bad_vat), contract(2))
    assert result['counts']['missing_identity'] == 1
    assert result['groups'] == []


def test_document_review_fails_if_expected_current_fields_have_changed():
    first, second = contract(1), contract(2)
    review = {'earlier': first['reference_number'], 'later': second['reference_number'],
              'expected': {first['reference_number']: {'amount_without_vat': '29999'}}, 'documents': {}}
    with pytest.raises(ValueError, match='επανέλεγχο'):
        analyse(first, second, reviews=[review])


def test_source_verified_identity_links_contracts_without_changing_original_vat(tmp_path):
    document = tmp_path / 'evidence.pdf'
    document.write_bytes(b'local evidence fingerprint')
    first, second = contract(1, beneficiary_vat_number='6907014166'), contract(2)
    identity = {'reference': first['reference_number'], 'contractor_vat': '987654321',
                'expected': {'beneficiary_vat_number': '6907014166'},
                'document': {'path': str(document), 'sha256': hashlib.sha256(document.read_bytes()).hexdigest()}}
    result = analyse(first, second, identities=[identity])
    assert result['counts']['grouped_contracts'] == 2
    assert first['beneficiary_vat_number'] == '6907014166'
    assert first['contractor_vat_normalized'] == '987654321'
    assert result['counts']['source_verified_identities'] == 1
