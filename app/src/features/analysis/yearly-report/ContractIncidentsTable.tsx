import { Fragment, useCallback, useEffect, useId, useLayoutEffect, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { useOverviewUi } from '../../../i18n/overview'
import { DataTable, type TableColumn } from './ReportCharts'
import data from './data/contractIncidents2026.generated.json'

export type ContractIncidentCategory = '1a' | '1b' | '2a' | '2b'

export const contractIncidentCounts = {
  '1a': data.categories['1a'].incident_count,
  '1b': data.categories['1b'].incident_count,
  '2a': data.categories['2a'].incident_count,
  '2b': data.categories['2b'].incident_count,
}

type Contract = {
  adam: string
  signed_date: string
  amount_without_vat: string
  title: string
}

const formatDate = (iso: string) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}/${iso.slice(0, 4)}`

function ContractTooltip({ anchor, title, id, close }: {
  anchor: DOMRect
  title: string
  id: string
  close: () => void
}) {
  const ref = useRef<HTMLDivElement>(null)
  const [position, setPosition] = useState({ left: 0, top: 0 })

  useLayoutEffect(() => {
    const node = ref.current
    if (!node) return
    const { width, height } = node.getBoundingClientRect()
    const left = Math.max(12, Math.min(anchor.left + (anchor.width - width) / 2, window.innerWidth - width - 12))
    const above = anchor.top - height - 8
    const top = above >= 8 ? above : anchor.bottom + 8
    setPosition({ left, top: Math.max(8, Math.min(top, window.innerHeight - height - 8)) })
  }, [anchor])

  useEffect(() => {
    const escape = (event: KeyboardEvent) => { if (event.key === 'Escape') close() }
    window.addEventListener('scroll', close, true)
    window.addEventListener('resize', close)
    document.addEventListener('keydown', escape)
    return () => {
      window.removeEventListener('scroll', close, true)
      window.removeEventListener('resize', close)
      document.removeEventListener('keydown', escape)
    }
  }, [close])

  return createPortal(
    <div ref={ref} id={id} role="tooltip" lang="el" className="yr-tooltip yr-contract-tooltip" style={position}>{title}</div>,
    document.body,
  )
}

function ContractLink({ contract }: { contract: Contract }) {
  const [anchor, setAnchor] = useState<DOMRect | null>(null)
  const id = useId()
  const close = useCallback(() => setAnchor(null), [])
  const show = (target: HTMLAnchorElement) => { if (contract.title) setAnchor(target.getBoundingClientRect()) }
  return <>
    <a href={`https://cerpp.eprocurement.gov.gr/khmdhs-opendata/contract/attachment/${contract.adam}`}
      target="_blank" rel="noopener noreferrer" data-contract-title={contract.title}
      aria-describedby={anchor ? id : undefined}
      onPointerEnter={event => show(event.currentTarget)} onPointerLeave={close}
      onFocus={event => show(event.currentTarget)} onBlur={close}>{contract.adam}</a>
    {anchor && <ContractTooltip anchor={anchor} title={contract.title} id={id} close={close} />}
  </>
}

export function ContractIncidentsTable({ category }: { category: ContractIncidentCategory }) {
  const ui = useOverviewUi()
  const money = new Intl.NumberFormat(ui.locale, { minimumFractionDigits: 2, maximumFractionDigits: 2 })
  const formatAmount = (value: string) => `${money.format(Number(value))} €`
  const columns: TableColumn[] = [
    { key: 'authority', label: ui('Φορέας') },
    { key: 'contractor', label: ui('Ανάδοχος') },
  ]
  if (category.startsWith('1')) columns.push({ key: 'signedDate', label: ui('Ημ/νία υπογραφής') })
  if (category.endsWith('a')) columns.push({ key: 'amount', label: ui('Ποσό'), numeric: true })
  columns.push({ key: 'contracts', label: ui(category === '1a' ? 'ΑΔΑΜ' : category === '1b' ? 'ΑΔΑΜ (ποσό)' : category === '2a' ? 'ΑΔΑΜ (ημερομηνία)' : 'ΑΔΑΜ (ημερομηνία / ποσό)') })
  const rows = data.categories[category].rows.map(row => ({
    authority: ui.organization(row.authority),
    contractor: row.contractor,
    signedDate: formatDate(row.signed_date),
    amount: row.amount_without_vat === null ? '—' : formatAmount(row.amount_without_vat),
    contracts: row.contracts.map((contract, index) => {
      const detail = category === '1a' ? null : category === '1b' ? formatAmount(contract.amount_without_vat)
        : category === '2a' ? formatDate(contract.signed_date)
          : `${formatDate(contract.signed_date)} / ${formatAmount(contract.amount_without_vat)}`
      return <Fragment key={contract.adam}>{index > 0 && ', '}
        <span className="yr-contract-entry"><ContractLink contract={contract} />{detail && <> ({detail})</>}</span>
      </Fragment>
    }),
  }))

  return <DataTable id={`contract-incidents-${category}`} className="yr-contract-incidents"
    summary={ui('Δείτε τις συμβάσεις')}
    columns={columns} rows={rows} />
}
