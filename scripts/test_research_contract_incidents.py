"""Regression checks for grouping whole incidents in the four requested tables."""

from datetime import date
from decimal import Decimal
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from scripts.research_contract_incidents import analyse, classify_incidents, frontend_data, render_html


def contract(identifier, signed, amount='30000', **changes):
    row = dict(reference_number=f'26SYMV{identifier:09d}', contract_signed_date=signed,
               amount_without_vat=Decimal(amount), authority_identity='vat:123456789',
               authority_vat='123456789', authority_name='Φορέας', contractor_vat='987654321',
               beneficiary_name='Ανάδοχος', amount_rows=1)
    row.update(changes)
    return row


def classified(*rows):
    return {category['code']: category['incidents'] for category in classify_incidents(rows)}


def test_three_same_day_contracts_are_one_incident_with_all_three_references():
    result = classified(*(contract(i,date(2026,6,1),str(20000+i*1000)) for i in [1,2,3]))
    assert len(result['1b']) == 1
    assert result['1b'][0]['contract_count'] == 3
    assert result['1b'][0]['references'] == ['26SYMV000000001','26SYMV000000002','26SYMV000000003']
    assert result['1b'][0]['total_without_vat'] == Decimal('66000')
    assert result['2b'] == []


def test_four_same_day_contracts_are_one_incident():
    result = classified(*(contract(i,date(2026,6,1),str(20000+i*1000)) for i in [1,2,3,4]))
    assert len(result['1b']) == 1
    assert result['1b'][0]['contract_count'] == 4


def test_mixed_same_day_values_stay_together_only_in_1b():
    result = classified(contract(1,date(2026,6,1),'24000'),contract(2,date(2026,6,1)),contract(3,date(2026,6,1)))
    assert result['1a'] == []
    assert len(result['1b']) == 1
    assert result['1b'][0]['references'] == ['26SYMV000000001','26SYMV000000002','26SYMV000000003']


def test_three_equal_same_day_values_are_one_incident_and_do_not_repeat_as_a_thirty_day_incident():
    result = classified(*(contract(i,date(2026,6,1)) for i in [1,2,3]))
    assert len(result['1a']) == 1
    assert result['1a'][0]['contract_count'] == 3
    assert result['1b'] == result['2a'] == result['2b'] == []


def test_successive_signatures_stay_in_one_incident_as_explicitly_requested():
    result = classified(contract(1,date(2026,6,1)),contract(2,date(2026,6,20)),contract(3,date(2026,7,10)))
    assert len(result['2a']) == 1
    assert result['2a'][0]['contract_count'] == 3
    assert result['2a'][0]['start'] == date(2026,6,1)
    assert result['2a'][0]['end'] == date(2026,7,10)


def test_successive_mixed_values_form_one_2b_incident():
    result = classified(contract(1,date(2026,6,1)),contract(2,date(2026,6,20),'25000'),contract(3,date(2026,7,10)))
    assert result['2a'] == []
    assert len(result['2b']) == 1
    assert result['2b'][0]['contract_count'] == 3


def test_equal_amount_subset_of_a_mixed_successive_incident_is_not_repeated_in_2a():
    result = classified(contract(1,date(2026,6,1)),contract(2,date(2026,6,10)),contract(3,date(2026,6,20),'25000'))
    assert result['2a'] == []
    assert len(result['2b']) == 1
    assert result['2b'][0]['references'] == ['26SYMV000000001','26SYMV000000002','26SYMV000000003']


def test_same_day_contracts_are_not_used_again_in_successive_incidents():
    result = classified(contract(1,date(2026,6,1),'24000'),contract(2,date(2026,6,1)),
                        contract(3,date(2026,6,20)),contract(4,date(2026,6,25)))
    assert result['1b'][0]['references'] == ['26SYMV000000001','26SYMV000000002']
    assert result['2a'][0]['references'] == ['26SYMV000000003','26SYMV000000004']
    references = [ref for incidents in result.values() for incident in incidents for ref in incident['references']]
    assert len(references) == len(set(references)) == 4


def test_thirty_day_gap_is_inclusive_and_thirty_one_day_gap_starts_a_new_incident():
    result = classified(contract(1,date(2026,1,1)),contract(2,date(2026,1,31)),contract(3,date(2026,3,3)))
    assert len(result['2a']) == 1
    assert result['2a'][0]['references'] == ['26SYMV000000001','26SYMV000000002']


@pytest.mark.parametrize('changes', [
    {'authority_identity':'vat:111111111'}, {'contractor_vat':'111111111'},
    {'contractor_vat':'6907014166'}, {'contractor_vat':None}, {'authority_identity':None},
])
def test_different_or_missing_identities_do_not_merge_into_one_incident(changes):
    assert all(not category['incidents'] for category in classify_incidents([
        contract(1,date(2026,6,1)),contract(2,date(2026,6,1),**changes)]))


def test_amounts_are_compared_exactly_including_cents():
    result = classified(contract(1,date(2026,6,1),'30000.00'),contract(2,date(2026,6,1),'30000.01'))
    assert result['1a'] == []
    assert len(result['1b']) == 1


def test_multiple_amount_rows_stop_the_report():
    with pytest.raises(ValueError,match='περισσότερες από μία'):
        analyse(dict(contracts=[contract(1,date(2026,6,1),amount_rows=2)]))


def test_four_tables_and_requested_contract_date_amount_format():
    snapshot = dict(meta={'snapshot_at':'2026-12-02T20:59:37+00:00'},
                    criteria={'start':'2026-01-01','end':'2026-12-02','minimum':'20000','maximum':'40000'},
                    contracts=[contract(1,date(2026,6,1)),contract(2,date(2026,6,1)),
                               contract(3,date(2026,6,20),'25000'),contract(4,date(2026,6,25),'27000')])
    html = render_html(analyse(snapshot))
    assert html.count('<table>') == 4
    assert '>26SYMV000000001</a> (30.000,00 €)' in html
    assert '>26SYMV000000003</a> (20/06/2026 / 25.000,00 €)' in html
    assert 'Πρώτη σύμβαση' not in html and 'Δεύτερη σύμβαση' not in html
    assert 'ζεύγ' not in html and 'συγκρίσ' not in html


def test_user_exclusion_is_applied_before_building_incidents():
    snapshot = dict(meta={},criteria={},contracts=[contract(1,date(2026,6,1)),contract(2,date(2026,6,1)),contract(3,date(2026,6,1))])
    result = analyse(snapshot,[{'reference':'26SYMV000000001','requested_by':'user'}])
    incident = result['categories'][0]['incidents'][0]
    assert incident['references'] == ['26SYMV000000002','26SYMV000000003']
    assert '26SYMV000000001' not in result['contracts']


def test_html_refuses_a_stale_result_with_a_contract_in_two_categories():
    result = analyse(dict(meta={},criteria={},contracts=[contract(1,date(2026,6,1)),contract(2,date(2026,6,1))]))
    result['categories'][1]['incidents'] = result['categories'][0]['incidents']
    with pytest.raises(ValueError,match='επαναλαμβάνεται'):
        render_html(result)


def test_frontend_export_contains_only_public_table_fields_and_original_titles():
    rows = [contract(1,date(2026,6,1)),contract(2,date(2026,6,1))]
    rows[0].update(title='Πρωτότυπος τίτλος «σύμβασης»', internal_note='Not a public table field')
    snapshot = dict(meta={'snapshot_at':'2026-12-02T20:59:37+00:00'},
                    criteria={'start':'2026-01-01','minimum':'20000','maximum':'40000'},contracts=rows)
    exported = frontend_data(analyse(snapshot))
    row = exported['categories']['1a']['rows'][0]
    assert set(row)=={'id','authority','contractor','signed_date','amount_without_vat','contracts'}
    assert set(row['contracts'][0])=={'adam','signed_date','amount_without_vat','title'}
    assert row['contracts'][0]['title']=='Πρωτότυπος τίτλος «σύμβασης»'
    assert exported['categories']['1a']['incident_count']==1


def test_documented_amount_correction_changes_the_published_value_and_grouping():
    snapshot = dict(meta={'snapshot_at':'2026-12-02T20:59:37+00:00'},
                    criteria={'start':'2026-01-01','end':'2026-12-02','minimum':'20000','maximum':'40000'},
                    contracts=[contract(1,date(2026,6,8),'23900'),contract(2,date(2026,6,8),'29611.20')])
    corrections = [{'reference':'26SYMV000000002','recorded_amount_without_vat':'29611.20','amount_without_vat':'23900.00'}]
    result = analyse(snapshot, corrections=corrections)
    assert [len(category['incidents']) for category in result['categories']] == [1, 0, 0, 0]
    assert result['contracts']['26SYMV000000002']['amount_without_vat'] == Decimal('23900.00')
    assert result['contracts']['26SYMV000000002']['recorded_amount_without_vat'] == Decimal('29611.20')
    assert result['amount_corrections'][0]['reference'] == '26SYMV000000002'
    assert 'σύμφωνα με το συμφωνητικό' in render_html(result)


def test_stale_amount_correction_stops_the_report():
    snapshot = dict(meta={}, criteria={}, contracts=[contract(1,date(2026,6,8),'25000')])
    with pytest.raises(ValueError, match='άλλαξε'):
        analyse(snapshot, corrections=[{'reference':'26SYMV000000001','recorded_amount_without_vat':'29611.20','amount_without_vat':'23880.00'}])


def test_corrected_amount_outside_the_range_removes_the_contract():
    snapshot = dict(meta={}, criteria={'minimum':'20000','maximum':'40000'},
                    contracts=[contract(1,date(2026,6,8)),contract(2,date(2026,6,8),'24800')])
    result = analyse(snapshot, corrections=[{'reference':'26SYMV000000002','recorded_amount_without_vat':'24800','amount_without_vat':'19999.99'}])
    assert all(not category['incidents'] for category in result['categories'])
