import { useMemo } from 'react'
import { useOverviewUi } from '../../../i18n/overview'
import ComponentTag from '../../../components/ComponentTag'
import { ColumnChart } from '../yearly-report/ReportCharts'
import { buildDirectAwardBins } from './directAwardBins'

type DirectAwardHistogramProps = {
  amounts: number[]
  totalCount?: number
  periodLabel?: string
  embedded?: boolean
}

export default function DirectAwardHistogram({
  amounts,
  totalCount,
  periodLabel: suppliedPeriodLabel,
  embedded = false,
}: DirectAwardHistogramProps) {
  const ui = useOverviewUi()
  const periodLabel = suppliedPeriodLabel ?? ui("2024–σήμερα")
  const total = totalCount ?? amounts.length
  const sectionClassName = embedded ? 'ca-section da-hist-embedded' : 'ca-section section-rule'
  const bins = useMemo(() => buildDirectAwardBins(amounts), [amounts])
  const eur = (value: number) => `${value.toLocaleString(ui.locale, { minimumFractionDigits: 1, maximumFractionDigits: 1 })} €`
  const awardBins = bins.map(bin => {
    const range = bin.hi === null
      ? ui("πάνω από {{v0}}", { v0: eur(bin.lo) })
      : `${eur(bin.lo)} – ${eur(bin.hi)}`
    const count = bin.count.toLocaleString(ui.locale)
    return {
      label: bin.hi === null ? `>${(bin.lo / 1_000).toLocaleString(ui.locale)}` : (bin.hi / 1_000).toLocaleString(ui.locale),
      value: bin.count,
      emphasis: bin.lo === 25_000,
      ariaLabel: ui("{{v0}}: {{v1}} αναθέσεις", { v0: range, v1: count }),
      tooltip: <><strong>{range}</strong><span>{count} {bin.count === 1 ? ui("ανάθεση") : ui("αναθέσεις")}</span></>,
    }
  })

  return (
    <section className={sectionClassName} aria-label={ui("Κατανομή Απευθείας Αναθέσεων")}>
      <ComponentTag name="DirectAwardHistogram" />

      <div className="ca-header section-head">
        <div className="eyebrow">{ui("Κατανομή")}</div>
        <h2>{ui("Απευθείας Αναθέσεις")}</h2>
        <p className="ca-header-note">
          {ui("Ανάλυση ")}{ui.language === 'en' ? 'of ' : ''}<strong>{total.toLocaleString(ui.locale)} {ui("απευθείας αναθέσεων")}</strong> ({periodLabel}). {ui("Το παρακάτω γράφημα παρουσιάζει τον αριθμό των απευθείας αναθέσεων ανά 5.000 ευρώ αξίας σύμβασης, χωρίς ΦΠΑ.")}
        </p>
      </div>

      <div className="ca-chart-block da-hist-chart-block">
        <div className="ca-chart-head">
          <div className="eyebrow">{ui("Πλήθος απευθείας αναθέσεων ανά κλιμάκιο 5.000 €.")}</div>
        </div>
        {bins.some(bin => bin.count > 0)
          ? <ColumnChart
              data={awardBins}
              formatAxis={value => value.toLocaleString(ui.locale)}
              color="#d3482d"
              mutedColor="#b9b2a5"
              maxBarWidth={Infinity}
              axisTitle={ui("Αξία ανάθεσης χωρίς ΦΠΑ, σε χιλιάδες ευρώ")}
              labelAnchor={Math.max(awardBins.findIndex(bin => bin.emphasis), 0)}
            />
          : <p className="ca-empty-note">{ui("Δεν βρέθηκαν απευθείας αναθέσεις.")}</p>
        }
        <p className="ca-sub-note">
          {ui("Κάθε κλιμάκιο περιλαμβάνει και το ανώτερο ποσό του. Για παράδειγμα, μια ανάθεση ακριβώς 30.000 € μετρά στο κλιμάκιο 25.000–30.000 €.")}
        </p>
        <p className="ca-sub-note da-hist-legal-note">
          {ui("Με τον ν. 4782/2021 το ανώτατο όριο της εκτιμώμενης δαπάνης μέχρι του οποίου μπορεί να συναφθεί σύμβαση με απευθείας ανάθεση αυξήθηκε (από 1.6.2021) από 20.000 ευρώ σε 30.000 ευρώ για τις συμβάσεις προμηθειών και γενικών υπηρεσιών και σε 60.000 ευρώ για τις δημόσιες συμβάσεις έργων ή κοινωνικών και άλλων ειδικών υπηρεσιών καθώς και έργων Τεχνολογίας Πληροφορικής και Επικοινωνιών με αντικείμενο την εξασφάλιση της διαλειτουργικότητας των ψηφιακών υπηρεσιών ή τον εκσυγχρονισμό των ψηφιακών εργαλείων της Κεντρικής Διοίκησης.")}</p>
      </div>
    </section>
  )
}
