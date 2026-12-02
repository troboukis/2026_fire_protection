import html
import json
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

SOURCE = Path('/private/tmp/firewatch_splitting_2026_live.json')
data = json.loads(SOURCE.read_text())
OUT = Path('/Users/troboukis/Code/fire_protection_2026/state/research/contract-splitting-2026-12-02')
OUT.mkdir(exist_ok=True, parents=True)
manifest = json.loads(Path('/private/tmp/firewatch_splitting_sources/manifest.json').read_text())
documents = {row['reference']: row for row in manifest}

# Narrow, source-backed review decisions; no database records are changed.
reposts = [
    ('26SYMV020063144', '26SYMV020064019', 'Ίδια σύμβαση 07/2026, ίδια απόφαση ανάθεσης και ίδιο ποσό. Η νεότερη ανάρτηση διορθώνει τον ΑΦΜ του αναδόχου στο συμφωνητικό.'),
    ('26SYMV019614570', '26SYMV019622480', 'Ίδια σύμβαση 9784, ίδια απόφαση ανάθεσης, ημερομηνία υπογραφής και ποσό. Διαδοχικές αναρτήσεις με προσθήκη ψηφιακής υπογραφής. Δεν μετρώνται ως δύο ανεξάρτητες αναθέσεις.'),
    ('26SYMV019409834', '26SYMV019696198', 'Ίδια σύμβαση 72797, ίδια απόφαση ανάθεσης και ποσό. Στη δεύτερη ανάρτηση διορθώνεται μονάδα μέτρησης στον πίνακα εργασιών.'),
    ('26SYMV019374335', '26SYMV019387443', 'Ίδια πρόσκληση 26PROC019321608, απόφαση ανάθεσης 365/2026, προσφορά 5274/29-06-2026 και ανάληψη υποχρέωσης Α-489/24-06-2026. Αλλάζουν πρωτόκολλο, ημερομηνία και διάρκεια. Δεν τεκμηριώνονται δύο ανεξάρτητες αναθέσεις· κρατούνται σε χωριστό έλεγχο.'),
    ('26SYMV019823487', '26SYMV019871860', 'Ίδια σύμβαση 9699, ίδιος ανάδοχος, απόφαση ανάθεσης, αντικείμενο και ποσό. Διαφορές στην ανάρτηση/υπογραφή. Δεν μετρώνται ως δύο ανεξάρτητες αναθέσεις.'),
    ('26SYMV019141200', '26SYMV019157909', 'Ίδια σύμβαση 9700, απόφαση ανάθεσης και ποσό. Η δεύτερη ανάρτηση διορθώνει το όνομα του υπογράφοντος αναδόχου από Χρήστος σε Νικόλαος Τάρκασης.'),
]
drop = {old for old, new, reason in reposts}
priority = {
    12: 'Τρεις χωριστές συμβάσεις την ίδια ημέρα, στον ίδιο ανάδοχο, με όμοιες περιγραφές εργασιών και ίδιους CPV, για Σταυρούπολη, Πολίχνη και Ευκαρπία. Ποσά και ΑΦΜ επιβεβαιώθηκαν στα τρία συμφωνητικά.',
    15: 'Τρεις χωριστές συμβάσεις την ίδια ημέρα για αποψίλωση αγροτικών δρόμων στις Δ.Ε. Κασσωπαίων, Εσπερίων και Θιναλίου. Στα συμφωνητικά ο φορέας είναι Δήμος Βόρειας Κέρκυρας και ο ανάδοχος Παντοκατ Τεχνική Κοινωνική Αστική Μη Κερδοσκοπική Εταιρεία. Ποσά και ΑΦΜ επιβεβαιώθηκαν.',
    18: 'Δύο χωριστά συμφωνητικά την ίδια ημέρα, 30.000 € χωρίς ΦΠΑ το καθένα, για συντήρηση πρασίνου στις Δ.Ε. Νέας Κυδωνίας και Ακρωτηρίου, με ίδιο ανάδοχο και CPV. Στα συμφωνητικά αναγράφονται 37.200 € με ΦΠΑ 24%.',
    19: 'Δύο χωριστά συμφωνητικά την ίδια ημέρα, 30.000 € χωρίς ΦΠΑ το καθένα, για απομάκρυνση βιομάζας σε ιδιωτικούς χώρους στις κοινότητες Αγίων Αναργύρων και Καματερού, με ίδιο ανάδοχο και CPV.',
}
notes = {
    1: 'Περιλαμβάνει διαφορετικά είδη εξοπλισμού και υπηρεσιακές μονάδες. Ξεχωρίζουν επαναλαμβανόμενες προμήθειες γυαλιών και επενδυτών. Το σύνολο αφορά ολόκληρη την ομάδα και δεν αποδίδεται σε ένα ενιαίο αντικείμενο.',
    2: 'Επαναλαμβανόμενες προμήθειες γαντιών αξίας 29.480 € και άλλα είδη εξοπλισμού. Απαιτείται έλεγχος υπηρεσιακής μονάδας και πιθανής επανάρτησης της σύμβασης 72/2026 πριν από άθροιση των ομοειδών προμηθειών.',
    3: 'Επαναλαμβανόμενες προμήθειες πυροσβεστικών κρανών, κυρίως 29.928 €. Οι περιγραφές αναφέρουν διαφορετικές υπηρεσιακές μονάδες και τύπους κρανών· χρειάζεται έλεγχος της αρμοδιότητας ανάθεσης κάθε μονάδας.',
    4: 'Περιλαμβάνει προμήθεια κινητής επιχειρησιακής μονάδας, διαδοχικές αναβαθμίσεις και στολές. Οι στολές αποτελούν διαφορετικό αντικείμενο. Χρειάζεται χωριστή εξέταση της μονάδας και των αναβαθμίσεών της.',
    5: 'Τέσσερις προμήθειες ζωνών των 29.400 € και δύο άλλες προμήθειες εξοπλισμού. Το σύνολο της ομάδας περιλαμβάνει διαφορετικά είδη και υπηρεσιακές μονάδες.',
    6: 'Πέντε διακριτοί αριθμοί συμβάσεων για εκχορτώσεις και εκθαμνώσεις στο Τμήμα Συντήρησης Υποδομής Θεσσαλονίκης, σε διάστημα 29 ημερών. Έλεγχος μεταδεδομένων· τα συμφωνητικά είναι σαρωμένα και δεν έχει ολοκληρωθεί ανάγνωση του σώματός τους.',
    7: 'Συναφείς μισθώσεις μηχανημάτων και καθαρισμοί για πυροπροστασία. Οι τρεις πρώτες υπογράφηκαν από 15/5 έως 4/6, η τέταρτη αφορά ΧΑΔΑ τον Αύγουστο.',
    8: 'Τέσσερις μισθώσεις μηχανημάτων πυρασφάλειας σε διαφορετικές δημοτικές ενότητες. Έλεγχος μεταδεδομένων· χρειάζεται επιβεβαίωση στα συμφωνητικά.',
    9: 'Συμφωνητικά δέσμευσης καυσόξυλων με επίκληση Π.Δ. 126/1986. Ειδικό αντικείμενο που χρειάζεται χωριστό έλεγχο πριν συσχετιστεί με το υπό εξέταση μοτίβο.',
    10: 'Συναφείς υπηρεσίες κοπής δένδρων, καθαρισμών και αποψιλώσεων. Χρειάζεται επιβεβαίωση ότι αφορούν την ίδια υπηρεσιακή μονάδα και ενιαία ανάγκη.',
    11: 'Τρεις υπηρεσίες βοτανίσματος/καθαρισμού για πυροπροστασία. Οι πρώτες δύο υπογράφηκαν σε διάστημα 26 ημερών.',
    13: 'Μετά την αφαίρεση της διορθωμένης επανάρτησης παραμένουν δύο συμβάσεις σε διαφορετικές τοποθεσίες και μήνες. Δεν μετριούνται δύο φορές τα 29.008 €.',
    14: 'Η σύμβαση 9784 έχει δύο αναρτήσεις και μετρά μία φορά. Παραμένουν δύο διακριτοί αριθμοί συμβάσεων, 9784 και 9820, προς έλεγχο.',
    16: 'Στρατιωτικές προμήθειες που αναφέρονται σε διαφορετικές μονάδες/εγκαταστάσεις. Χρειάζεται επιβεβαίωση της πραγματικής αναθέτουσας μονάδας και του αντικειμένου.',
    17: 'Συμφωνητικά δέσμευσης καυσόξυλων με επίκληση Π.Δ. 126/1986. Ειδικό αντικείμενο, χωρίς έλεγχο του εφαρμοζόμενου καθεστώτος σε αυτή τη φάση.',
    21: 'Διαφορετικά είδη υλικών και στρατιωτικές εγκαταστάσεις. Η κοινή ταυτότητα φορέα και αναδόχου δεν αρκεί για συσχέτιση αντικειμένου.',
    22: 'Ίδιος τίτλος και ποσό σε απόσταση 62 ημερών. Πρέπει να επιβεβαιωθεί αν πρόκειται για νέα ανάθεση, επανάρτηση ή τροποποίηση.',
    23: 'Ίδιο αντικείμενο και ποσό σε απόσταση 51 ημερών. Χρειάζεται έλεγχος νέας ανάθεσης έναντι επανάρτησης/τροποποίησης.',
    24: 'Ίδιο αντικείμενο και ποσό σε απόσταση 51 ημερών. Χρειάζεται έλεγχος νέας ανάθεσης έναντι επανάρτησης/τροποποίησης.',
    27: 'Αποψίλωση και συντήρηση δικτύου πυρασφάλειας: διακριτά αντικείμενα. Δεν προκρίνεται στην πρώτη επιλογή συναφών αναθέσεων.',
    28: 'Συναφείς καθαρισμοί σε διαφορετικά τμήματα και σε απόσταση μηνών. Χρειάζεται έλεγχος προγραμματισμού και αναθέτουσας μονάδας.',
    29: 'Η μία εγγραφή είναι 2η τροποποίηση σύμβασης. Δεν έχει επιβεβαιωθεί ότι πρόκειται για δύο νέες ανεξάρτητες αναθέσεις.',
    30: 'Δύο προμήθειες στολών σε απόσταση 35 ημερών. Χρειάζεται επιβεβαίωση της πραγματικής υπηρεσιακής μονάδας και των προδιαγραφών.',
    31: 'Δύο συναφείς μισθώσεις/εργασίες καθαρισμού για πυροπροστασία σε απόσταση 10 ημερών.',
    32: 'Καθαρισμοί βλάστησης σε διαφορετικά τμήματα του Ληθαίου, σε διαφορετικούς μήνες. Χρειάζεται έλεγχος τεχνικών φακέλων.',
    33: 'Δύο υπηρεσίες πυροπροστασίας σε απόσταση επτά ημερών. Ο πρώτος τίτλος είναι γενικός· χρειάζεται έλεγχος του σώματος των συμφωνητικών.',
    34: 'Κοπή αγριόχορτων και καθαρισμός περιαστικών αλσών σε απόσταση μηνών. Χρειάζεται εξέταση των τεχνικών περιγραφών.',
    36: 'Κοπή χόρτων και πυροπροστασία της ίδιας δημοτικής ενότητας σε απόσταση 25 ημερών. Ο δεύτερος τίτλος χρειάζεται εξειδίκευση από το συμφωνητικό.',
    37: 'Δύο συμβάσεις εκχορτώσεων σε διάστημα πέντε ημερών, για τομείς ΣΚΑ και Θήβας του Τμήματος Συντήρησης Υποδομής Αθηνών.',
    38: 'Συναφείς σιδηροδρομικοί καθαρισμοί, με διαφορετικές περιοχές και απόσταση 86 ημερών. Χρειάζεται έλεγχος αναθέτουσας μονάδας.',
    39: 'Κρουνοί και αντλίες/βυτία πυρόσβεσης την ίδια ημέρα. Διαφορετικά είδη προμηθειών· χρειάζονται οι τεχνικές προδιαγραφές για συσχέτιση.',
    40: 'Υπηρεσίες μηχανικού/πιστοποιητικών για διαφορετικά κτίρια την ίδια ημέρα. Χρειάζεται έλεγχος ορθού χαρακτηρισμού και καθεστώτος ανάθεσης.',
    41: 'Διαφορετικές τοποθεσίες και περιγραφές εργασιών, σε απόσταση 32 ημερών. Δεν έχει επιβεβαιωθεί ενιαίο αντικείμενο.',
    42: 'Καθαρισμός οικοπέδων και συντήρηση νησίδας σε απόσταση μηνών. Δεν έχει επιβεβαιωθεί ενιαίο αντικείμενο.',
    43: 'Μίσθωση υδροφόρων και καθαρισμός κοινόχρηστων χώρων: διαφορετικά αντικείμενα, δεν προκρίνεται στην πρώτη επιλογή.',
    44: 'Υπηρεσίες μηχανικού για πυροπροστασία διαφορετικών εγκαταστάσεων σε διαδοχικές ημέρες. Χρειάζεται επιβεβαίωση τεχνικού αντικειμένου και χαρακτηρισμού.',
    45: 'Συμφωνητικά με στρατιωτικό φορέα ως αντισυμβαλλόμενο. Χρειάζεται ειδικός έλεγχος του είδους της συναλλαγής και της ημερομηνίας του πρώτου συμφωνητικού.',
    46: 'Συναφείς εργασίες σε διαφορετικές δημοτικές ενότητες τον Ιανουάριο και τον Νοέμβριο. Χαμηλή χρονική εγγύτητα.',
}
retained = []
for group in data['groups']:
    current = dict(group)
    current['rows'] = [dict(row) for row in group['rows'] if row['reference_number'] not in drop]
    if len(current['rows']) < 2:
        continue
    current['count'] = len(current['rows'])
    current['total_without_vat'] = str(sum((Decimal(row['amount_without_vat']) for row in current['rows']), Decimal(0)))
    current['priority'] = current['group_id'] in priority
    current['review_note'] = priority.get(current['group_id']) or notes[current['group_id']]
    current['authority_display'] = ' / '.join(current['authority_labels'])
    current['contractor_display'] = current['contractor_names'][0]
    if current['group_id'] == 15:
        current['authority_display'] = 'ΔΗΜΟΣ ΒΟΡΕΙΑΣ ΚΕΡΚΥΡΑΣ'
        current['contractor_display'] = 'Παντοκατ Τεχνική Κοινωνική Αστική Μη Κερδοσκοπική Εταιρεία'
    if current['authority_identity'] == 'vat:094038689':
        current['authority_display'] = 'ΣΙΔΗΡΟΔΡΟΜΟΙ ΕΛΛΑΔΟΣ Μ.Α.Ε. (ΟΣΕ)'
    for row in current['rows']:
        row['source_url'] = 'https://cerpp.eprocurement.gov.gr/khmdhs-opendata/contract/attachment/' + row['reference_number']
        row['pdf_fields_reviewed'] = current['priority']
    retained.append(current)

assert len(retained) == 42
assert sum(len(group['rows']) for group in retained) == 136
assert len(drop) == 6
assert len({row['reference_number'] for group in retained for row in group['rows']}) == 136
for group in retained:
    assert len({row['contractor_vat_normalized'] for row in group['rows']}) == 1
    assert len({row['authority_identity'] for row in group['rows']}) == 1
    assert all(Decimal('20000') <= Decimal(row['amount_without_vat']) <= Decimal('40000') for row in group['rows'])
    if group['priority']:
        assert all(documents[row['reference_number']]['status'] == 'downloaded' for row in group['rows'])
        assert len({row['contract_signed_date'] for row in group['rows']}) == 1
        assert len({row['auction_ref_no'] for row in group['rows']}) == group['count']

export = {'snapshot': data['meta'], 'criteria': data['criteria'], 'raw_screen_counts': data['counts'],
    'review_counts': {'retained_groups': len(retained), 'retained_contract_records': sum(group['count'] for group in retained), 'priority_groups': len(priority), 'separate_reposting_pairs': len(reposts)},
    'groups': retained, 'posting_review': [{'earlier': a, 'later': b, 'reason': reason} for a,b,reason in reposts],
    'missing_contractor_identity': data['missing_identity'],
    'limitation': 'Screening of collected contracts only. Four priority groups were checked against PDF agreements for identities, dates, objects and amounts. Remaining groups need document review. No legal finding is made.'}
(OUT / 'contract-splitting-2026.json').write_text(json.dumps(export, ensure_ascii=False, indent=2) + '\n')

def esc(value):
    return html.escape(str(value or ''))

def eur(value):
    return f'{Decimal(value):,.2f}'.replace(',', '\0').replace('.', ',').replace('\0', '.') + ' €'

def day(value):
    return datetime.fromisoformat(value).strftime('%d/%m/%Y')

def source(reference):
    return '<a href="https://cerpp.eprocurement.gov.gr/khmdhs-opendata/contract/attachment/' + esc(reference) + '">' + esc(reference) + '</a>'

ordered = sorted(retained, key=lambda group: (not group['priority'], [12,15,18,19].index(group['group_id']) if group['priority'] else group['group_id']))
summary_rows = []
details = []
for group in ordered:
    gid = group['group_id']
    label = 'Προτεραιότητα ελέγχου' if group['priority'] else 'Χρειάζεται έλεγχος εγγράφων'
    summary_rows.append(f'<tr><td><a href="#group-{gid}">{gid}</a></td><td>{esc(group["authority_display"])}</td><td>{esc(group["contractor_display"])}</td><td>{group["count"]}</td><td class="number">{eur(group["total_without_vat"])}</td><td>{label}</td></tr>')
    rows = []
    for row in group['rows']:
        cpv = ', '.join(sorted(set(item['code'] for item in row['cpvs'])))
        rows.append(f'<tr><td>{source(row["reference_number"])}</td><td>{day(row["contract_signed_date"])}</td><td class="number">{eur(row["amount_without_vat"])}</td><td>{esc(row["title"])}</td><td>{esc(row["short_descriptions"])}</td><td>{esc(cpv)}</td><td>{esc(row["contract_number"])}</td></tr>')
    body = ''.join(rows)
    searchable = group['authority_display'] + ' ' + group['contractor_display'] + ' ' + group['contractor_vat'] + ' ' + ' '.join(row['title'] or '' for row in group['rows'])
    details.append(f'<section class="group" id="group-{gid}" data-search="{esc(searchable)}"><p class="status">{label}</p><h2>{gid}. {esc(group["authority_display"])} → {esc(group["contractor_display"])}</h2><p>ΑΦΜ αναδόχου: <strong>{esc(group["contractor_vat"])}</strong> · {group["count"]} εγγραφές · σύνολο ομάδας χωρίς ΦΠΑ: <strong>{eur(group["total_without_vat"])}</strong></p><p>{esc(group["review_note"])}</p><div class="scroll"><table><thead><tr><th>Σύμβαση / πηγή ΚΗΜΔΗΣ</th><th>Υπογραφή</th><th>Αξία χωρίς ΦΠΑ</th><th>Πρωτότυπος τίτλος</th><th>Πρωτότυπη περιγραφή</th><th>CPV</th><th>Αρ. σύμβασης</th></tr></thead><tbody>{body}</tbody></table></div></section>')

repost_html = ''.join(f'<tr><td>{source(a)}</td><td>{source(b)}</td><td>{esc(reason)}</td></tr>' for a,b,reason in reposts)
snapshot = datetime.fromisoformat(data['meta']['snapshot_at']).astimezone(ZoneInfo('Europe/Athens')).strftime('%d/%m/%Y %H:%M')
document = '''<!doctype html><html lang="el"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Πιθανές κατατμήσεις συμβάσεων — αρχικός έλεγχος 2026</title><style>
*{box-sizing:border-box}body{font-family:Arial,sans-serif;color:#202625;background:#fff;margin:0;padding:36px 5%;line-height:1.55}h1{font-size:30px;max-width:950px;line-height:1.2}h2{font-size:21px;line-height:1.35}p{max-width:1100px}a{color:#145c85}table{border-collapse:collapse;width:100%;font-size:14px;text-align:left}th,td{padding:10px 12px;border-bottom:1px solid #dfe5e2;vertical-align:top}th{background:#edf3ef;color:#173b2d}td.number{white-space:nowrap;text-align:right;font-variant-numeric:tabular-nums}.scroll{overflow-x:auto;margin:18px 0}.group{border-top:2px solid #c9d7cd;margin-top:45px;padding-top:22px;scroll-margin-top:15px}.group table{min-width:1200px}.group td:nth-child(4),.group td:nth-child(5){min-width:250px;max-width:450px;overflow-wrap:anywhere}.status{font-size:13px;font-weight:bold;color:#356148;text-transform:uppercase;letter-spacing:.03em}input{width:min(700px,100%);padding:12px;border:1px solid #9cafa2;font-size:16px;margin-bottom:12px}.small{color:#58635d;font-size:14px}summary{cursor:pointer;font-size:19px;font-weight:bold;padding:10px 0}footer{margin-top:42px;border-top:1px solid #ddd;padding-top:15px}@media print{input,.search-label{display:none}body{padding:12px}.group{break-before:page}.scroll{overflow:visible}.group table{min-width:0;font-size:10px}.group td:nth-child(4),.group td:nth-child(5){min-width:0}a{color:#202625}}
</style><h1>Πιθανές κατατμήσεις συμβάσεων<br>Αρχικός έλεγχος 2026</h1>'''
document += f'<p class="small">Ανάγνωση βάσης: {snapshot}, ώρα Ελλάδας. Περίοδος υπογραφής: 01/01/2026–02/12/2026.</p><p>Κριτήρια: τουλάχιστον δύο απευθείας αναθέσεις, ίδιος φορέας και ίδιος ΑΦΜ αναδόχου, καθεμία από 20.000 έως 40.000 € χωρίς ΦΠΑ, συμπεριλαμβανομένων των ορίων. Τα ποσά είναι αξίες συμβάσεων, όχι πληρωμές. Εφαρμόστηκαν οι κανόνες της ετήσιας αναφοράς για ακυρώσεις και νεότερες εκδόσεις.</p><p><strong>46 ομάδες / 146 εγγραφές</strong> πέρασαν το αρχικό φίλτρο. Μετά τον χωριστό έλεγχο έξι ζευγών επαναναρτήσεων/διορθώσεων παραμένουν <strong>42 ομάδες / 136 εγγραφές</strong> σε ομάδες τουλάχιστον δύο. Οι <strong>τέσσερις πρώτες ομάδες</strong> επιβεβαιώθηκαν στα συμφωνητικά ως προς φορέα, ανάδοχο, ημερομηνία, αντικείμενο και ποσά. Αποτελούν προτεραιότητες έρευνας· δεν συνιστούν διαπίστωση παράβασης.</p><p class="small">Το αρχικό φίλτρο περιέλαβε 473 συμβάσεις στο εύρος ποσών. Δέκα εγγραφές δεν είχαν πλήρη/έγκυρο ΑΦΜ αναδόχου και δεν ομαδοποιήθηκαν. Η κάλυψη αφορά τις συλλεγμένες εγγραφές του FireWatch. Στα υπουργεία και στους μεγάλους φορείς χρειάζεται επιπλέον έλεγχος της πραγματικής υπηρεσιακής μονάδας που ανέθεσε κάθε σύμβαση.</p>'
document += '<label class="search-label" for="search">Αναζήτηση στις αναλυτικές ομάδες</label><br><input id="search" type="search" placeholder="Φορέας, ανάδοχος, ΑΦΜ ή τίτλος"><div class="scroll"><table><thead><tr><th>Ομάδα</th><th>Φορέας</th><th>Ανάδοχος</th><th>Εγγραφές</th><th>Σύνολο χωρίς ΦΠΑ</th><th>Έλεγχος</th></tr></thead><tbody>' + ''.join(summary_rows) + '</tbody></table></div>'
document += ''.join(details)
document += '<section class="group"><h2>Χωριστός έλεγχος επαναναρτήσεων / διορθώσεων</h2><p>Κάθε ζεύγος αντιμετωπίστηκε συντηρητικά ως μία διαδικασία για τον εντοπισμό πιθανών κατατμήσεων. Διατηρούνται και οι δύο πηγές για επαλήθευση. Δεν έγινε καμία αλλαγή στη βάση.</p><div class="scroll"><table><thead><tr><th>Παλαιότερη ανάρτηση</th><th>Νεότερη ανάρτηση</th><th>Εύρημα ελέγχου</th></tr></thead><tbody>' + repost_html + '</tbody></table></div></section>'
document += '<footer class="small">Τα πρωτότυπα συμφωνητικά ανοίγουν μέσω των συνδέσμων ΚΗΜΔΗΣ. Οι υπόλοιπες ομάδες βασίζονται σε τίτλους/περιγραφές και μεταδεδομένα της βάσης και χρειάζονται ανάγνωση των εγγράφων. Δεν χρησιμοποιήθηκε αυτόματη βαθμολογία πιθανότητας.</footer><script>const normalize=s=>s.normalize("NFD").replace(/[\\u0300-\\u036f]/g,"").toLocaleLowerCase("el").replaceAll("ς","σ");document.querySelector("#search").addEventListener("input",e=>{const q=normalize(e.target.value);document.querySelectorAll("section[data-search]").forEach(s=>s.hidden=!normalize(s.dataset.search).includes(q));});</script></html>'
(OUT / 'contract-splitting-2026.html').write_text(document)
print(json.dumps({'groups': len(retained), 'records': sum(g['count'] for g in retained), 'priority': [dict(group_id=g['group_id'], authority=g['authority_display'], contractor=g['contractor_display'], amount=g['total_without_vat'], amounts=[r['amount_without_vat'] for r in g['rows']]) for g in ordered if g['priority']], 'html': str(OUT / 'contract-splitting-2026.html')}, ensure_ascii=False, indent=2))
