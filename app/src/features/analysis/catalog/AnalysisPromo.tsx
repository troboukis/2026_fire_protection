import { useOverviewUi } from '../../../i18n/overview'
import { useSectionPreferences } from '../../../lib/sectionPreferences'
import { isPagePublished } from '../../../routing/localizedHref'
import { LocalizedLink as Link } from '../../../routing/LocalizedLink'
import ComponentTag from '../../../components/ComponentTag'
import { fireSeasonReview } from './fireSeasonReview'
import './AnalysisPromo.css'

type PromoItem = {
  eyebrow?: string
  title: string
  detail: string
  to: string
  reloadDocument: boolean
  publishedAt?: string
  format?: 'PDF'
  cta?: string
}

// The first item is the featured analysis; the others form the index beside it.
// Reorder the array to change which analysis is featured.
const items: readonly PromoItem[] = [
  {
    title: 'Ετήσια αναφορά FireWatch 2026',
    detail: 'Οι απευθείας αναθέσεις, το ζήτημα με τις κατατμήσεις συμβάσεων, η καθυστέρηση στον προγραμματισμό των προληπτικών έργων.',
    to: '/analysis/yearly_report',
    reloadDocument: false,
    publishedAt: '2026-11-21',
    cta: 'Διαβάστε την αναφορά',
  },
  {
    eyebrow: 'WWF, Flame, FireWatch',
    title: fireSeasonReview.title,
    detail: fireSeasonReview.description,
    to: fireSeasonReview.to,
    reloadDocument: fireSeasonReview.reloadDocument,
    publishedAt: fireSeasonReview.publishedAt,
    format: 'PDF',
    cta: 'Διαβάστε την ανασκόπηση',
  },
  {
    eyebrow: 'Δυτική Αττική',
    title: 'Εξερευνήστε το δίκτυο συμβάσεων έργων AntiNERO',
    detail: 'Πότε έπρεπε να ολοκληρωθεί κάθε έργο και πότε ολοκληρώθηκε στην πράξη, σύμφωνα με τα διαθέσιμα δημόσια έγγραφα στη Διαύγεια.',
    to: '/analysis/antinero-west-attica',
    reloadDocument: false,
    publishedAt: '2026-09-12',
  },
  {
    eyebrow: 'AntiNERO',
    title: 'Πώς επηρέασαν τα AntiNERO έργα τη μεγάλη πυρκαγιά της Δυτικής Αττικής το 2026;',
    detail: 'WWF, Flame και FireWatch παρουσιάζουν μία ανάλυση της μεγαλύτερης πυρκαγιάς του 2026.',
    to: '/analysis/west-attica-fire-2026/',
    reloadDocument: true,
    publishedAt: '2026-09-14',
  },
]

function PromoMeta({ item }: { item: PromoItem }) {
  const ui = useOverviewUi()
  return (
    <span className="analysis-promo__meta">
      {item.eyebrow && <span>{ui(item.eyebrow)}</span>}
      {item.publishedAt && (
        <time className="analysis-promo__meta-extra" dateTime={item.publishedAt}>{ui.format.date(item.publishedAt)}</time>
      )}
      {item.format && <span>{item.format}</span>}
    </span>
  )
}

export default function AnalysisPromo() {
  const ui = useOverviewUi()
  const { unpublishedPages } = useSectionPreferences()
  const [lead, ...others] = items.filter(item => isPagePublished(item.to, unpublishedPages))
  if (!lead) return null

  return (
    <section className="analysis-promo" aria-label={ui('Προτεινόμενες αναλύσεις')}>
      <ComponentTag name="AnalysisPromo" />
      {isPagePublished('/analysis', unpublishedPages) && <div className="analysis-promo__header">
        <Link className="analysis-promo__all" to="/analysis">
          <span>{ui('Όλες οι αναλύσεις')}</span>
          <span className="analysis-promo__arrow" aria-hidden="true">→</span>
        </Link>
      </div>}
      <div className="analysis-promo__body">
        <Link className="analysis-promo__lead" to={lead.to} reloadDocument={lead.reloadDocument}>
          <PromoMeta item={lead} />
          <h2>{ui(lead.title)}</h2>
          <p>{ui(lead.detail)}</p>
          <span className="analysis-promo__action">
            <span>{ui(lead.cta ?? 'Περισσότερα')}</span>
            <span className="analysis-promo__arrow" aria-hidden="true">↗</span>
          </span>
        </Link>
        <ul className="analysis-promo__index">
          {others.map((item) => (
            <li key={item.to}>
              <Link className="analysis-promo__item" to={item.to} reloadDocument={item.reloadDocument}>
                <PromoMeta item={item} />
                <h3>{ui(item.title)}</h3>
                <span className="analysis-promo__arrow" aria-hidden="true">↗</span>
              </Link>
            </li>
          ))}
        </ul>
      </div>
    </section>
  )
}
