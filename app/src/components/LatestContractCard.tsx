import { useProcurementI18n } from '../i18n/useProcurementI18n'
import type { KeyboardEvent } from 'react'
import { useLocalizedNavigate as useNavigate } from '../routing/useLocalizedNavigate'
import { usePagePublished } from '../lib/sectionPreferences'
import BeneficiaryLink from './BeneficiaryLink'
import type { ContractModalContract } from './ContractModal'

export type LatestContractCardView = {
  sourceValues?: ContractModalContract['sourceValues']
  id: string
  who: string
  what: string
  when: string
  why: string
  signedAt?: string
  beneficiary: string
  beneficiaryVat?: string | null
  beneficiaryGemi?: string | null
  contractType: string
  howMuch: string
  documentUrl?: string | null
  municipalityKey?: string | null
  orgIsMunicipality?: boolean
  sortDate?: string | null
}

type Props = {
  item: LatestContractCardView
  onOpen?: (id: string) => void
  onMunicipalityClick?: (key: string) => void
  contractTypeTransform?: (value: string) => string
}

function isMunicipalityOrgLabel(value: string): boolean {
  return value.trim().toLocaleUpperCase('el-GR').startsWith('ΔΗΜΟΣ ')
}

export default function LatestContractCard({ item, onOpen, onMunicipalityClick, contractTypeTransform }: Props) {
  const { p, format, category, description, organization } = useProcurementI18n()
  const navigate = useNavigate()
  const clickable = typeof onOpen === 'function'
  const transformedContractType = contractTypeTransform ? contractTypeTransform(item.contractType) : item.contractType
  const municipalityClickable = usePagePublished('/municipalities') && (item.orgIsMunicipality === true || isMunicipalityOrgLabel(item.who)) && !!item.municipalityKey
  const visibleTitle = item.what.trim() || '—'

  const openMunicipality = () => {
    if (!item.municipalityKey) return
    if (onMunicipalityClick) {
      onMunicipalityClick(item.municipalityKey)
      return
    }
    navigate(`/municipalities?municipality=${encodeURIComponent(item.municipalityKey)}`)
  }

  const handleKeyDown = (e: KeyboardEvent<HTMLElement>) => {
    if (!clickable) return
    if (e.key === 'Enter' || e.key === ' ') onOpen(item.id)
  }

  const handleHeaderKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    if (!municipalityClickable) return
    if (e.key === 'Enter' || e.key === ' ') {
      e.preventDefault()
      e.stopPropagation()
      openMunicipality()
    }
  }

  return (
    <article
      className="wire-item"
      role={clickable ? 'button' : undefined}
      tabIndex={clickable ? 0 : undefined}
      onClick={clickable ? () => onOpen(item.id) : undefined}
      onKeyDown={handleKeyDown}
    >
      <div
        className={`wire-item__head${municipalityClickable ? ' wire-item__head--clickable' : ''}`}
        role={municipalityClickable ? 'link' : undefined}
        tabIndex={municipalityClickable ? 0 : undefined}
        onClick={municipalityClickable ? (e) => { e.stopPropagation(); openMunicipality() } : undefined}
        onKeyDown={handleHeaderKeyDown}
      >
        {municipalityClickable ? (
          <span className="eyebrow wire-item__org">{organization(item.who)}</span>
        ) : (
          <span className="eyebrow wire-item__org">{organization(item.who)}</span>
        )}
        <span className="wire-item__date">{item.sourceValues ? format.date(item.sourceValues.displayDate !== undefined ? item.sourceValues.displayDate : item.sourceValues.submittedAt) : item.when}</span>
      </div>
      <h2 className="wire-item__title--four-lines" lang="el" title={item.what}>{visibleTitle}</h2>
      <div className="wire-item__rule" aria-hidden="true" />
      <p className="wire-item__subtitle">{description(item.why)}</p>
      <div className="wire-item__footer">
        <p className="wire-item__amount">
          <span>{item.sourceValues ? format.currency(item.sourceValues.withoutVat, { maximumFractionDigits: 0 }) : item.howMuch}</span>
          <span className="wire-item__arrow">→</span>
          <BeneficiaryLink
            name={item.beneficiary}
            gemi={item.beneficiaryGemi}
            className="wire-item__beneficiary beneficiary-link"
            stopPropagation
          />
        </p>
        <p className="wire-item__type">{category(transformedContractType)}</p>
      </div>
      <p className="wire-item__date">{p('signedDate', { date: item.sourceValues ? format.date(item.sourceValues.signedAt) : item.signedAt ?? '—' })}</p>
      {item.documentUrl && (
        <p className="wire-item__link">
          <a
            href={item.documentUrl}
            target="_blank"
            rel="noreferrer"
            onClick={(e) => e.stopPropagation()}
          >
            {p('openDocument')}
          </a>
        </p>
      )}
    </article>
  )
}
