import municipalities from '../public/municipality_regions.json'

// Reviewed ignition municipalities by Copernicus ID. Neither the perimeter's
// commune nor the municipality with the largest burned area identifies ignition.
// Leave new fires unlinked until their origin has been checked.
const originKeys: Partial<Record<number, string>> = {
  // Fire Service incident reports, 28–31 July 2026 (current_fires).
  601665: '9144', // Καλαμάκι Θηβών https://x.com/pyrosvestiki/status/2083546068017365168
  584088: '9144', // Ξηρονομή https://x.com/pyrosvestiki/status/2083412199498781096
  581396: '9314', // Ασώματος
  577315: '9314', // Σακτούρια
  577194: '9294', // Πάρος

  // Fire Service records for Achaia, https://www.hellenicparliament.gr/UserFiles/67715b2c-ec81-4f0c-ad6a-476a34d732bd/13041665.pdf
  278314: '9134', // Συχαινά Πατρών
  278643: '9132', // Ερύμανθος
  // https://civilprotection.gov.gr/sites/default/files/2025-08/CivProGR_20250808.pdf
  278315: '9219', // Κερατέα
  275495: '9148', // Παραγάλι, https://psaxna.gr/φωτιά-στο-παραγάλι/
  275497: '9067', // Μαυροπηγή, https://kozan.gr/archives/638600
  // WWF Ελλάς, Ανασκόπηση αντιπυρικής περιόδου 2025, p. 6.
  278150: '9266', // Χίος
  278143: '9088', // Γυμνότοπος
  278130: '9116', // Ζάκυνθος
  275490: '9209', // Κύθηρα
  275085: '9247', // Φενεός
  272070: '9266', // Χίος

  // Fire Service, data/fires/Dasikes_Pyrkagies_2024.xls, matched by date and coordinates.
  244662: '9246', // Δερβένι
  239037: '9014', // Μεσορόπη
  237570: '9220', // Βαρνάβας
  237462: '9054', // Σέρρες
  234120: '9005', // Προσοτσάνη, 17 July (EFFIS detection on 18 July)
  232443: '9266', // Χίος
  232023: '9132', // Ερύμανθος
}

export function fireOrigin(id: number) {
  return municipalities.find(row => row.municipality_id === originKeys[id])
}
