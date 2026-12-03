"""Offline checks for financial filtering and version-chain double counting."""

from datetime import date
from decimal import Decimal
from pathlib import Path
import hashlib
import json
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


def case_review(data, decisions, ids=None):
    return {'year': 2026, 'catalogue': [
        {'group_id': (ids or {}).get(g['group_id'], g['group_id']),
         'authority_identity': g['authority_identity'], 'contractor_vat': g['contractor_vat'],
         'references': [r['reference_number'] for r in g['rows']]} for g in data['groups']],
        'decisions': decisions}


def test_case_subset_recalculates_counts_totals_and_pairs_and_preserves_input():
    original = analyse(contract(1), contract(2), contract(3))
    refs = [r['reference_number'] for r in original['groups'][0]['rows']]
    decision = {'group_id': 24, 'reviewer': 'user', 'action': 'retain',
                'expected_references': refs, 'retained_references': refs[1:], 'reason': 'Διαφορετικό έργο'}
    result = research.apply_case_reviews(original, case_review(original, [decision], {1: 24}))
    group = result['groups'][0]
    assert group['group_id'] == 24
    assert result['counts']['grouped_contracts'] == group['count'] == 2
    assert group['total_without_vat'] == Decimal('60000')
    assert len(group['pairs']) == 1
    assert len(original['groups'][0]['rows']) == 3
    assert result['case_review_exclusions'][0]['reference'] == refs[0]


def test_whole_case_exclusion_keeps_other_case_number_and_original_history():
    original = analyse(contract(1), contract(2), contract(3, organization_vat_number='222222222'),
                       contract(4, organization_vat_number='222222222'))
    last = original['groups'][1]
    decision = {'group_id': 30, 'reviewer': 'user', 'action': 'exclude',
                'expected_references': [r['reference_number'] for r in last['rows']], 'reason': 'Όχι κατάτμηση'}
    result = research.apply_case_reviews(original, case_review(original, [decision], {1: 24, 2: 30}))
    assert [g['group_id'] for g in result['groups']] == [24]
    assert result['automatic_screen_counts']['qualifying_groups'] == 2
    assert len(result['case_review_exclusions']) == 2


def test_assistant_review_cannot_silently_discard_explicit_user_selection():
    original = analyse(contract(1), contract(2))
    refs = [r['reference_number'] for r in original['groups'][0]['rows']]
    decisions = [dict(group_id=1, reviewer='user', action='retain', expected_references=refs,
                      retained_references=refs, reason='Κράτησέ τα'),
                 dict(group_id=1, reviewer='assistant', action='exclude', expected_references=refs, reason='Αλλαγή')]
    with pytest.raises(ValueError, match='κράτησε ρητά'):
        research.apply_case_reviews(original, case_review(original, decisions))


def test_case_review_is_invalidated_when_contract_set_changes():
    original = analyse(contract(1), contract(2))
    review = case_review(original, [])
    review['catalogue'][0]['references'].append('26SYMV000000003')
    with pytest.raises(ValueError, match='Άλλαξαν οι συμβάσεις'):
        research.apply_case_reviews(original, review)


def test_pending_case_is_separate_from_the_main_list():
    original = analyse(contract(1), contract(2))
    refs = [r['reference_number'] for r in original['groups'][0]['rows']]
    decision = dict(group_id=1, reviewer='assistant', action='pending', expected_references=refs,
                    retained_references=refs, reason='Χρειάζονται τεχνικές προδιαγραφές')
    result = research.apply_case_reviews(original, case_review(original, [decision]))
    assert result['groups'] == []
    assert result['counts']['qualifying_groups'] == result['counts']['grouped_contracts'] == 0
    assert result['counts']['pending_groups'] == 1
    assert result['counts']['pending_contracts'] == 2
    assert result['pending_groups'][0]['group_id'] == 1


def test_document_net_value_overrides_mislabelled_gross_only_in_research(tmp_path):
    original = analyse(contract(1, amount_without_vat=Decimal('29611.20')), contract(2))
    refs = [r['reference_number'] for r in original['groups'][0]['rows']]
    evidence = tmp_path / 'contract.pdf'
    evidence.write_bytes(b'PDF source evidence')
    document = {'reference': refs[0], 'path': str(evidence),
                'sha256': hashlib.sha256(evidence.read_bytes()).hexdigest(), 'pages': [2]}
    decision = dict(group_id=1, reviewer='assistant', action='retain', expected_references=refs,
                    retained_references=refs, reason='Ποσό με ΦΠΑ στη θέση του καθαρού', documents=[document],
                    field_corrections=[{'reference': refs[0], 'field': 'amount_without_vat',
                                        'before': '29611.20', 'after': '23880.00', 'source_page': 2}])
    result = research.apply_case_reviews(original, case_review(original, [decision]))
    assert result['groups'][0]['total_without_vat'] == Decimal('53880.00')
    assert result['groups'][0]['rows'][0]['database_amount_without_vat'] == Decimal('29611.20')
    assert original['groups'][0]['rows'][0]['amount_without_vat'] == Decimal('29611.20')


def test_document_value_correction_without_source_evidence_is_rejected():
    original = analyse(contract(1), contract(2))
    refs = [r['reference_number'] for r in original['groups'][0]['rows']]
    decision = dict(group_id=1, reviewer='assistant', action='retain', expected_references=refs,
                    retained_references=refs, reason='Διόρθωση',
                    field_corrections=[{'reference': refs[0], 'field': 'amount_without_vat',
                                        'before': '30000', 'after': '24000', 'source_page': 2}])
    with pytest.raises(ValueError, match='ελεγμένη σελίδα'):
        research.apply_case_reviews(original, case_review(original, [decision]))


def test_ministry_review_keeps_every_screened_contract_per_contractor():
    review = json.loads((ROOT / 'state/research/contract-splitting-2026-12-02/posting-review.json').read_text())['case_reviews']
    catalogue = [g for g in review['catalogue'] if g['authority_identity'] == 'vat:996673084']
    assert {g['group_id'] for g in catalogue} == {1, 5, 14, 15, 18, 29}
    assert sum(len(g['references']) for g in catalogue) == 50
    for group in catalogue:
        decisions = [d for d in review['decisions'] if d['group_id'] == group['group_id']]
        assert len(decisions) == 1
        decision = decisions[0]
        assert decision['reviewer'] == 'user'
        assert decision['action'] == 'retain'
        assert set(decision['retained_references']) == set(group['references'])
        assert decision['presentation'] == 'authority_contractor'
        assert not decision.get('subcases')
