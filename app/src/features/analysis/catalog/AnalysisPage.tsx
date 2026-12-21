import PageSections, { PageSection } from '../../../components/PageSections'
import type { ComponentProps } from 'react'
import { useSectionPreferences } from '../../../lib/sectionPreferences'
import { isPagePublished } from '../../../routing/localizedHref'
import AnalysisCard from './AnalysisCard'
import { fireSeasonReview } from './fireSeasonReview'
import './AnalysisCatalog.css'

const cards: ComponentProps<typeof AnalysisCard>[] = [
  {
    to: '/analysis/methodology_guide',
    title: 'Οδηγός μεθοδολογίας: πώς συλλέγουμε τις συμβάσεις πυροπροστασίας',
    description: 'Η μέθοδος του FireWatch βήμα προς βήμα, για δημοσιογράφους που θέλουν να καταγράψουν τις δημόσιες δαπάνες για την πυροπροστασία στη χώρα τους.',
    imageSrc: `${import.meta.env.BASE_URL}social/methodology-guide.svg`,
    imageAlt: 'Διάγραμμα Venn με κωδικούς CPV, θετικές και αρνητικές λέξεις-κλειδιά',
    publishedAt: '2026-11-18',
  },
  { ...fireSeasonReview, imageFit: 'contain' },
  {
    to: '/analysis/yearly_report',
    title: 'Ετήσια αναφορά 2026: οι δαπάνες για την πυροπροστασία',
    description: 'Οι συμβάσεις του ΚΗΜΔΗΣ και οι πληρωμές της Διαύγειας για το 2026. Οι απευθείας αναθέσεις, οι κατατμήσεις συμβάσεων και οι καθυστερήσεις στους προγραμματισμούς των έργων. Ενημερώνεται κάθε μέρα έως το τέλος της χρονιάς.',
    imageSrc: `${import.meta.env.BASE_URL}social/yearly-report-2026.svg`,
    imageAlt: 'Ραβδόγραμμα με τα δύο μέρη του συνόλου δαπανών του 2026: συμβάσεις και πληρωμές',
    publishedAt: '2026-11-21',
  },
  {
    to: '/analysis/west-attica-fire-2026/',
    title: 'Πώς επηρέασαν τα AntiNERO έργα τη μεγάλη πυρκαγιά της Δυτικής Αττικής το 2026;',
    description: 'WWF, Flame και FireWatch παρουσιάζουν μία ανάλυση της μεγαλύτερης πυρκαγιάς του 2026.',
    imageSrc: `${import.meta.env.BASE_URL}social/west-attica-fire-2026.png`,
    imageAlt: 'Χάρτης της μεγάλης πυρκαγιάς στη Δυτική Αττική και τη Βοιωτία το 2026',
    publishedAt: '2026-09-14',
    reloadDocument: true,
  },
  {
    to: '/analysis/antinero-west-attica',
    title: 'Συμβάσεις AntiNERO στη Δυτική Αττική',
    description: 'Περιηγηθείτε στο «δίκτυο» των συμβάσεων και εγγράφων από τη Διαύγεια για τα έργα AntiNERO στη Δυτική Αττική. Δείτε τους αναδόχους, τα ποσά και το ιστορικό κάθε σύμβασης από την ανάθεση έως την παραλαβή του έργου.',
    imageSrc: `${import.meta.env.BASE_URL}social/antinero-west-attica.png`,
    imageAlt: 'Δίκτυο συμβάσεων και αποφάσεων AntiNERO στη Δυτική Αττική',
    publishedAt: '2026-09-12',
  },
  {
    to: '/analysis/statistics',
    title: 'Στατιστική Ανάλυση',
    description: 'Δείτε τη στατιστική εικόνα των δημόσιων συμβάσεων πυροπροστασίας από το 2024 έως σήμερα, με στοιχεία για τις δαπάνες, τις απευθείας αναθέσεις και τους αναδόχους.',
    imageSrc: `${import.meta.env.BASE_URL}social/statistical-analysis.png`,
    imageAlt: 'Διάγραμμα της στατιστικής ανάλυσης συμβάσεων πυροπροστασίας',
    metadata: '↻ Τα δεδομένα ενημερώνονται αυτόματα',
  },
]

export default function AnalysisPage() {
  const { unpublishedPages } = useSectionPreferences()
  const sortedCards = cards
    .filter(card => isPagePublished(card.to, unpublishedPages))
    .sort((a, b) => (b.publishedAt ?? '').localeCompare(a.publishedAt ?? ''))

  return (
    <main className="analysis-catalog">
      <PageSections page="/analysis">
        {sortedCards.map(card => (
          <PageSection key={card.to} id={card.to === fireSeasonReview.to ? 'fire-season-review-2026' : card.to.split('/').filter(Boolean).slice(-1)[0].replace(/_/g, '-')}>
            <AnalysisCard {...card} />
          </PageSection>
        ))}
      </PageSections>
    </main>
  )
}
