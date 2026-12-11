import PageSections, { PageSection } from '../components/PageSections'
import { translatedOrganizationName } from '../i18n/organizationNames'
import { useProcurementI18n } from '../i18n/useProcurementI18n'
import { useEffect, useMemo, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import AmountSummary from '../components/AmountSummary'
import BeneficiaryLink from '../components/BeneficiaryLink'
import ContractModal, { type ContractModalContract } from '../components/ContractModal'
import ComponentTag from '../components/ComponentTag'
import DataLoadingCard from '../components/DataLoadingCard'
import SearchableSelectFilter from '../components/SearchableSelectFilter'
import { attachBeneficiaryGemi } from '../lib/beneficiaryGemi'
import { summarizeContractAmounts } from '../lib/contractAmount'
import { downloadContractDocument } from '../lib/contractDocument'
import { loadContractModal } from '../lib/contractModal'
import { buildCpvFilterIndex, matchesContractCpv, type CpvFilterIndex, type CpvFilterRow } from '../lib/cpvFilter'
import { MAX_SEARCH_QUERY_LENGTH, matchesSearchQuery } from '../lib/searchQuery'
import { supabase } from '../lib/supabase'

type ContractRow = {
  id: number
  contract_signed_date: string | null
  organization_value: string | null
  title: string | null
  short_descriptions?: string | null
  reference_number: string | null
  cpv_value: string | null
  procedure_type_value: string | null
  beneficiary_name: string | null
  beneficiary_vat_number: string | null
  beneficiary_gemi: string | null
  amount_without_vat: number | null
  diavgeia_ada: string | null
  prev_reference_no?: string | null
  next_ref_no?: string | null
  cancelled?: boolean | null
  is_modified?: boolean | null
  total_count: number
}

type ContractSort = 'date_desc' | 'date_asc' | 'amount_desc' | 'amount_asc'

function clean(v: unknown): string {
  if (v == null) return ''
  const s = String(v).trim()
  if (!s || s.toLowerCase() === 'nan' || s.toLowerCase() === 'none') return ''
  return s
}

function normalizeMunicipalityToken(v: string): string {
  return v
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/ς/g, 'σ')
    .replace(/\s+/g, ' ')
    .trim()
    .toUpperCase()
}

function isoDateDaysAgo(days: number): string {
  const d = new Date()
  d.setDate(d.getDate() - days)
  const tzOffsetMs = d.getTimezoneOffset() * 60_000
  return new Date(d.getTime() - tzOffsetMs).toISOString().slice(0, 10)
}

function isoToday(): string {
  const d = new Date()
  const tzOffsetMs = d.getTimezoneOffset() * 60_000
  return new Date(d.getTime() - tzOffsetMs).toISOString().slice(0, 10)
}

function truncateWords(value: string, maxWords: number): string {
  const text = clean(value)
  if (!text) return '—'
  const words = text.split(/\s+/).filter(Boolean)
  if (words.length <= maxWords) return text
  return `${words.slice(0, maxWords).join(' ')} ...`
}

function cleanText(v: unknown): string | null {
  const s = clean(v)
  return s || null
}

type ContractsPageInitialFilters = {
  q: string
  procedure: string
  dateFrom: string
  dateTo: string
  minAmount: string
  organizationKeys: string[]
  regionKey: string
  municipalityKey: string
}

function parseIsoDateParam(value: string | null, fallback: string): string {
  const next = clean(value)
  return /^\d{4}-\d{2}-\d{2}$/.test(next) ? next : fallback
}

function parseContractsPageFilters(searchParams: URLSearchParams): ContractsPageInitialFilters {
  const organizationKeys = Array.from(
    new Set(
      searchParams
        .getAll('organizationKey')
        .flatMap((value) => value.split(','))
        .map((value) => clean(value))
        .filter(Boolean),
    ),
  )

  return {
    q: clean(searchParams.get('q')),
    procedure: clean(searchParams.get('procedure')),
    dateFrom: parseIsoDateParam(searchParams.get('dateFrom'), isoDateDaysAgo(30)),
    dateTo: parseIsoDateParam(searchParams.get('dateTo'), isoToday()),
    minAmount: clean(searchParams.get('minAmount')),
    organizationKeys,
    regionKey: clean(searchParams.get('regionKey')),
    municipalityKey: clean(searchParams.get('municipalityKey')),
  }
}

function chunk<T>(items: T[], size: number): T[][] {
  const out: T[][] = []
  for (let index = 0; index < items.length; index += size) out.push(items.slice(index, index + size))
  return out
}

function matchesScopedQuery(row: ContractRow, q: string): boolean {
  return matchesSearchQuery([
    row.title,
    row.short_descriptions,
    row.organization_value,
    translatedOrganizationName(row.organization_value ?? ''),
    row.beneficiary_name,
    row.cpv_value,
    row.reference_number,
  ].join(' '), q)
}

function filterContractRowsByQuery(rows: ContractRow[], q: string): ContractRow[] {
  if (!clean(q)) return rows

  const matchedIds = new Set(rows.filter((row) => matchesScopedQuery(row, q)).map((row) => row.id))
  const linkedReferences = new Map<string, Set<string>>()

  const link = (leftValue: unknown, rightValue: unknown) => {
    const left = clean(leftValue)
    const right = clean(rightValue)
    if (!left || !right) return
    if (!linkedReferences.has(left)) linkedReferences.set(left, new Set())
    if (!linkedReferences.has(right)) linkedReferences.set(right, new Set())
    linkedReferences.get(left)!.add(right)
    linkedReferences.get(right)!.add(left)
  }

  for (const row of rows) {
    link(row.reference_number, row.prev_reference_no)
    link(row.reference_number, row.next_ref_no)
  }

  const matchedReferences = new Set(
    rows
      .filter((row) => matchedIds.has(row.id))
      .map((row) => clean(row.reference_number))
      .filter(Boolean),
  )
  const pending = [...matchedReferences]
  while (pending.length > 0) {
    const reference = pending.pop()!
    for (const linked of linkedReferences.get(reference) ?? []) {
      if (matchedReferences.has(linked)) continue
      matchedReferences.add(linked)
      pending.push(linked)
    }
  }

  return rows.filter((row) => matchedIds.has(row.id) || matchedReferences.has(clean(row.reference_number)))
}

function dedupeContractRows(rows: ContractRow[]): ContractRow[] {
  return Array.from(
    new Map(
      rows.map((row) => [row.id, row] as const),
    ).values(),
  )
}

async function attachContractDescriptions(rows: ContractRow[], signal: AbortSignal): Promise<ContractRow[]> {
  const missingIds = Array.from(new Set(rows
    .filter((row) => row.short_descriptions === undefined)
    .map((row) => row.id)))
  const descriptions = new Map<number, string | null>()
  const batches = chunk(missingIds, 200)

  for (const group of chunk(batches, 4)) {
    await Promise.all(group.map(async (ids) => {
      const { data, error } = await supabase
        .from('procurement')
        .select('id, short_descriptions')
        .in('id', ids)
        .abortSignal(signal)
      if (error) throw error
      for (const row of (data ?? []) as Array<{ id: number; short_descriptions: string | null }>) {
        descriptions.set(row.id, row.short_descriptions)
      }
    }))
  }

  return rows.map((row) => ({
    ...row,
    short_descriptions: row.short_descriptions ?? descriptions.get(row.id) ?? null,
  }))
}

function sortContractRows(rows: ContractRow[], sort: ContractSort): ContractRow[] {
  return [...rows].sort((a, b) => {
    if (sort === 'amount_desc' || sort === 'amount_asc') {
      if (a.amount_without_vat == null && b.amount_without_vat != null) return 1
      if (a.amount_without_vat != null && b.amount_without_vat == null) return -1
      const aAmount = Number(a.amount_without_vat ?? 0)
      const bAmount = Number(b.amount_without_vat ?? 0)
      const byAmount = sort === 'amount_desc' ? bAmount - aAmount : aAmount - bAmount
      if (byAmount !== 0) return byAmount
    }

    const byDate = sort === 'date_asc'
      ? clean(a.contract_signed_date).localeCompare(clean(b.contract_signed_date))
      : clean(b.contract_signed_date).localeCompare(clean(a.contract_signed_date))
    if (byDate !== 0) return byDate

    return sort === 'date_asc' ? a.id - b.id : b.id - a.id
  })
}

async function loadContractsPageRows(args: {
  dateFrom: string
  dateTo: string
}): Promise<ContractRow[]> {
  const { data, error } = await supabase.rpc('get_contracts_page_snapshot', {
    p_date_from: args.dateFrom || null,
    p_date_to: args.dateTo || null,
  })

  if (error) throw error
  const payload = (data ?? {}) as { rows?: ContractRow[] }
  return dedupeContractRows(Array.isArray(payload.rows) ? payload.rows : [])
}

async function loadOrganizationScopedRows(organizationKeys: string[], dateFrom: string, dateTo: string): Promise<ContractRow[]> {
  if (!organizationKeys.length) return []

  const pageSize = 1000
  const procurements: Array<{
    id: number
    organization_key: string | null
    contract_signed_date: string | null
    title: string | null
    reference_number: string | null
    procedure_type_value: string | null
    contract_budget: number | null
    budget: number | null
    diavgeia_ada: string | null
  }> = []

  let from = 0
  while (true) {
    const to = from + pageSize - 1
    const { data, error } = await supabase
      .from('procurement')
      .select('id, organization_key, contract_signed_date, title, reference_number, procedure_type_value, contract_budget, budget, diavgeia_ada')
      .in('organization_key', organizationKeys)
      .not('contract_signed_date', 'is', null)
      .gte('contract_signed_date', dateFrom)
      .lte('contract_signed_date', dateTo)
      .order('contract_signed_date', { ascending: false })
      .order('id', { ascending: false })
      .range(from, to)

    if (error) throw error

    const rows = (data ?? []) as typeof procurements
    procurements.push(...rows)
    if (rows.length < pageSize) break
    from += pageSize
  }

  const organizationByKey = new Map<string, string>()
  const { data: orgRows } = await supabase
    .from('organization')
    .select('organization_key, organization_normalized_value, organization_value')
    .in('organization_key', organizationKeys)

  for (const row of ((orgRows ?? []) as Array<{
    organization_key: string
    organization_normalized_value: string | null
    organization_value: string | null
  }>)) {
    organizationByKey.set(row.organization_key, clean(row.organization_normalized_value) || clean(row.organization_value) || row.organization_key)
  }

  const procurementIds = procurements.map((row) => row.id)
  const paymentsByProcurementId = new Map<number, {
    amount_without_vat: number | null
    beneficiary_name: string | null
    beneficiary_vat_number: string | null
    beneficiary_gemi: string | null
  }>()
  const cpvByProcurementId = new Map<number, string>()

  for (const ids of chunk(procurementIds, 200)) {
    const [{ data: paymentRows }, { data: cpvRows }] = await Promise.all([
      supabase
        .from('payment')
        .select('procurement_id, beneficiary_name, beneficiary_vat_number, amount_without_vat')
        .in('procurement_id', ids),
      supabase
        .from('cpv')
        .select('procurement_id, cpv_value')
        .in('procurement_id', ids),
    ])

    const paymentMap = new Map<number, Array<{
      beneficiary_name: string | null
      beneficiary_vat_number: string | null
      amount_without_vat: number | null
    }>>()
    for (const row of ((paymentRows ?? []) as Array<{
      procurement_id: number
      beneficiary_name: string | null
      beneficiary_vat_number: string | null
      amount_without_vat: number | null
    }>)) {
      if (!paymentMap.has(row.procurement_id)) paymentMap.set(row.procurement_id, [])
      paymentMap.get(row.procurement_id)!.push(row)
    }

    const enrichedPaymentRows = await attachBeneficiaryGemi((paymentRows ?? []) as Array<{
      procurement_id: number
      beneficiary_name: string | null
      beneficiary_vat_number: string | null
      beneficiary_gemi?: string | null
      amount_without_vat: number | null
    }>)

    for (const [procurementId, rows] of paymentMap.entries()) {
      const amountWithoutVat = rows.reduce<number | null>((sum, row) => {
        if (row.amount_without_vat == null || Number.isNaN(Number(row.amount_without_vat))) return sum
        return (sum ?? 0) + Number(row.amount_without_vat)
      }, null)
      const beneficiaryNames = Array.from(new Set(rows.map((row) => clean(row.beneficiary_name)).filter(Boolean)))
      const beneficiaryVatNumbers = Array.from(new Set(rows.map((row) => clean(row.beneficiary_vat_number)).filter(Boolean)))
      const beneficiaryGemis = Array.from(new Set(
        enrichedPaymentRows
          .filter((row) => row.procurement_id === procurementId)
          .map((row) => clean(row.beneficiary_gemi))
          .filter(Boolean),
      ))
      paymentsByProcurementId.set(procurementId, {
        amount_without_vat: amountWithoutVat,
        beneficiary_name: beneficiaryNames.join(' | ') || null,
        beneficiary_vat_number: beneficiaryVatNumbers.join(' | ') || null,
        beneficiary_gemi: beneficiaryGemis.join(' | ') || null,
      })
    }

    const cpvMap = new Map<number, string[]>()
    for (const row of ((cpvRows ?? []) as Array<{ procurement_id: number; cpv_value: string | null }>)) {
      const cpvValue = clean(row.cpv_value)
      if (!cpvValue) continue
      if (!cpvMap.has(row.procurement_id)) cpvMap.set(row.procurement_id, [])
      const values = cpvMap.get(row.procurement_id)!
      if (!values.includes(cpvValue)) values.push(cpvValue)
    }
    for (const [procurementId, values] of cpvMap.entries()) {
      cpvByProcurementId.set(procurementId, values.join(' | '))
    }
  }

  return dedupeContractRows(procurements.map((row) => {
    const payment = paymentsByProcurementId.get(row.id)
    return {
      id: row.id,
      contract_signed_date: row.contract_signed_date,
      organization_value: clean(row.organization_key) ? organizationByKey.get(clean(row.organization_key)!) ?? clean(row.organization_key) : null,
      title: row.title,
      reference_number: row.reference_number,
      cpv_value: cpvByProcurementId.get(row.id) ?? null,
      procedure_type_value: row.procedure_type_value,
      beneficiary_name: payment?.beneficiary_name ?? null,
      beneficiary_vat_number: payment?.beneficiary_vat_number ?? null,
      beneficiary_gemi: payment?.beneficiary_gemi ?? null,
      amount_without_vat: payment?.amount_without_vat ?? row.contract_budget ?? row.budget ?? null,
      diavgeia_ada: row.diavgeia_ada,
      total_count: 0,
    }
  }))
}

async function loadRegionScopedRows(regionKey: string, dateFrom: string, dateTo: string): Promise<ContractRow[]> {
  if (!regionKey) return []

  const currentYear = new Date().getFullYear()
  const startYear = Number(dateFrom.slice(0, 4))
  const endYear = Math.min(currentYear, Number(dateTo.slice(0, 4)))
  const years = Array.from({ length: Math.max(endYear - startYear + 1, 0) }, (_, index) => startYear + index)

  const results = await Promise.all(years.map(async (year) => {
    const { data, error } = await supabase.rpc('get_region_contracts', {
      p_region_key: regionKey,
      p_year: year,
      p_limit: null,
      p_offset: 0,
    })
    if (error) throw error
    return (data ?? []) as Array<{
      procurement_id: number
      contract_signed_date: string | null
      organization_value: string | null
      title: string | null
      procedure_type_value: string | null
      beneficiary_name: string | null
      amount_without_vat: number | null
      diavgeia_ada: string | null
      reference_number: string | null
    }>
  }))

  const allRows = results.flat()
    .filter((row) => {
      const signedAt = clean(row.contract_signed_date)
      return signedAt >= dateFrom && signedAt <= dateTo
    })

  const procurementIds = allRows.map((row) => row.procurement_id)
  const cpvByProcurementId = new Map<number, string>()

  for (const ids of chunk(procurementIds, 200)) {
    const { data: cpvRows } = await supabase
      .from('cpv')
      .select('procurement_id, cpv_value')
      .in('procurement_id', ids)

    const cpvMap = new Map<number, string[]>()
    for (const row of ((cpvRows ?? []) as Array<{ procurement_id: number; cpv_value: string | null }>)) {
      const cpvValue = clean(row.cpv_value)
      if (!cpvValue) continue
      if (!cpvMap.has(row.procurement_id)) cpvMap.set(row.procurement_id, [])
      const values = cpvMap.get(row.procurement_id)!
      if (!values.includes(cpvValue)) values.push(cpvValue)
    }
    for (const [procurementId, values] of cpvMap.entries()) {
      cpvByProcurementId.set(procurementId, values.join(' | '))
    }
  }

  return dedupeContractRows(allRows.map((row) => ({
    id: row.procurement_id,
    contract_signed_date: row.contract_signed_date,
    organization_value: row.organization_value,
    title: row.title,
    reference_number: row.reference_number,
    cpv_value: cpvByProcurementId.get(row.procurement_id) ?? null,
    procedure_type_value: row.procedure_type_value,
    beneficiary_name: row.beneficiary_name,
    beneficiary_vat_number: null,
    beneficiary_gemi: null,
    amount_without_vat: row.amount_without_vat,
    diavgeia_ada: row.diavgeia_ada,
    total_count: 0,
  })))
}

async function loadMunicipalityScopedRows(municipalityKey: string, dateFrom: string, dateTo: string): Promise<ContractRow[]> {
  if (!municipalityKey) return []

  const pageSize = 1000
  const procurements: Array<{
    id: number
    organization_key: string | null
    contract_signed_date: string | null
    title: string | null
    reference_number: string | null
    procedure_type_value: string | null
    contract_budget: number | null
    budget: number | null
    diavgeia_ada: string | null
  }> = []

  let from = 0
  while (true) {
    const to = from + pageSize - 1
    const { data, error } = await supabase
      .from('procurement')
      .select('id, organization_key, contract_signed_date, title, reference_number, procedure_type_value, contract_budget, budget, diavgeia_ada')
      .eq('municipality_key', municipalityKey)
      .not('contract_signed_date', 'is', null)
      .gte('contract_signed_date', dateFrom)
      .lte('contract_signed_date', dateTo)
      .order('contract_signed_date', { ascending: false })
      .order('id', { ascending: false })
      .range(from, to)

    if (error) throw error

    const rows = (data ?? []) as typeof procurements
    procurements.push(...rows)
    if (rows.length < pageSize) break
    from += pageSize
  }

  const { data: municipalityRows } = await supabase
    .from('municipality')
    .select('municipality_normalized_value, municipality_value')
    .eq('municipality_key', municipalityKey)
    .limit(1)

  const municipalityLabel = ((municipalityRows ?? []) as Array<{
    municipality_normalized_value: string | null
    municipality_value: string | null
  }>).map((row) => clean(row.municipality_normalized_value) || clean(row.municipality_value))
    .find(Boolean) ?? null

  const organizationKeys = Array.from(new Set(
    procurements
      .map((row) => cleanText(row.organization_key))
      .filter(Boolean),
  )) as string[]

  const organizationByKey = new Map<string, string>()
  for (const keys of chunk(organizationKeys, 200)) {
    const { data: orgRows } = await supabase
      .from('organization')
      .select('organization_key, organization_normalized_value, organization_value')
      .in('organization_key', keys)

    for (const row of ((orgRows ?? []) as Array<{
      organization_key: string
      organization_normalized_value: string | null
      organization_value: string | null
    }>)) {
      organizationByKey.set(row.organization_key, clean(row.organization_normalized_value) || clean(row.organization_value) || row.organization_key)
    }
  }

  const procurementIds = procurements.map((row) => row.id)
  const paymentsByProcurementId = new Map<number, {
    amount_without_vat: number | null
    beneficiary_name: string | null
    beneficiary_vat_number: string | null
    beneficiary_gemi: string | null
  }>()
  const cpvByProcurementId = new Map<number, string>()

  for (const ids of chunk(procurementIds, 200)) {
    const [{ data: paymentRows }, { data: cpvRows }] = await Promise.all([
      supabase
        .from('payment')
        .select('procurement_id, beneficiary_name, beneficiary_vat_number, amount_without_vat')
        .in('procurement_id', ids),
      supabase
        .from('cpv')
        .select('procurement_id, cpv_value')
        .in('procurement_id', ids),
    ])

    const paymentMap = new Map<number, Array<{
      beneficiary_name: string | null
      beneficiary_vat_number: string | null
      amount_without_vat: number | null
    }>>()
    for (const row of ((paymentRows ?? []) as Array<{
      procurement_id: number
      beneficiary_name: string | null
      beneficiary_vat_number: string | null
      amount_without_vat: number | null
    }>)) {
      if (!paymentMap.has(row.procurement_id)) paymentMap.set(row.procurement_id, [])
      paymentMap.get(row.procurement_id)!.push(row)
    }

    const enrichedPaymentRows = await attachBeneficiaryGemi((paymentRows ?? []) as Array<{
      procurement_id: number
      beneficiary_name: string | null
      beneficiary_vat_number: string | null
      beneficiary_gemi?: string | null
      amount_without_vat: number | null
    }>)

    for (const [procurementId, rows] of paymentMap.entries()) {
      const amountWithoutVat = rows.reduce<number | null>((sum, row) => {
        if (row.amount_without_vat == null || Number.isNaN(Number(row.amount_without_vat))) return sum
        return (sum ?? 0) + Number(row.amount_without_vat)
      }, null)
      const beneficiaryNames = Array.from(new Set(rows.map((row) => clean(row.beneficiary_name)).filter(Boolean)))
      const beneficiaryVatNumbers = Array.from(new Set(rows.map((row) => clean(row.beneficiary_vat_number)).filter(Boolean)))
      const beneficiaryGemis = Array.from(new Set(
        enrichedPaymentRows
          .filter((row) => row.procurement_id === procurementId)
          .map((row) => clean(row.beneficiary_gemi))
          .filter(Boolean),
      ))
      paymentsByProcurementId.set(procurementId, {
        amount_without_vat: amountWithoutVat,
        beneficiary_name: beneficiaryNames.join(' | ') || null,
        beneficiary_vat_number: beneficiaryVatNumbers.join(' | ') || null,
        beneficiary_gemi: beneficiaryGemis.join(' | ') || null,
      })
    }

    const cpvMap = new Map<number, string[]>()
    for (const row of ((cpvRows ?? []) as Array<{ procurement_id: number; cpv_value: string | null }>)) {
      const cpvValue = clean(row.cpv_value)
      if (!cpvValue) continue
      if (!cpvMap.has(row.procurement_id)) cpvMap.set(row.procurement_id, [])
      const values = cpvMap.get(row.procurement_id)!
      if (!values.includes(cpvValue)) values.push(cpvValue)
    }
    for (const [procurementId, values] of cpvMap.entries()) {
      cpvByProcurementId.set(procurementId, values.join(' | '))
    }
  }

  return dedupeContractRows(procurements.map((row) => {
    const payment = paymentsByProcurementId.get(row.id)
    return {
      id: row.id,
      contract_signed_date: row.contract_signed_date,
      organization_value: clean(row.organization_key)
        ? organizationByKey.get(clean(row.organization_key)!) ?? clean(row.organization_key)
        : municipalityLabel,
      title: row.title,
      reference_number: row.reference_number,
      cpv_value: cpvByProcurementId.get(row.id) ?? null,
      procedure_type_value: row.procedure_type_value,
      beneficiary_name: payment?.beneficiary_name ?? null,
      beneficiary_vat_number: payment?.beneficiary_vat_number ?? null,
      beneficiary_gemi: payment?.beneficiary_gemi ?? null,
      amount_without_vat: payment?.amount_without_vat ?? row.contract_budget ?? row.budget ?? null,
      diavgeia_ada: row.diavgeia_ada,
      total_count: 0,
    }
  }))
}

export default function ContractsPage() {
  const { p, t, format, category, description, cpv: cpvLabel, organization: organizationText, periodLabel } = useProcurementI18n()
  const [searchParams] = useSearchParams()
  const initialFilters = useMemo(() => parseContractsPageFilters(searchParams), [searchParams])
  const hasScopedSource =
    initialFilters.organizationKeys.length > 0 ||
    Boolean(initialFilters.regionKey) ||
    Boolean(initialFilters.municipalityKey)
  const [sourceRows, setSourceRows] = useState<ContractRow[]>([])
  const [loading, setLoading] = useState(true)
  const [loadFailed, setLoadFailed] = useState(false)
  const [selectedContract, setSelectedContract] = useState<ContractModalContract | null>(null)
  const [openingContractId, setOpeningContractId] = useState<number | null>(null)
  const [q, setQ] = useState(initialFilters.q)
  const [procedure, setProcedure] = useState(initialFilters.procedure)
  const [cpv, setCpv] = useState('')
  const [cpvIndex, setCpvIndex] = useState<CpvFilterIndex>(new Map())
  const [cpvLoading, setCpvLoading] = useState(true)
  const [cpvFailed, setCpvFailed] = useState(false)
  const [procedureOptions, setProcedureOptions] = useState<string[]>([])
  const [municipalityNameTokens, setMunicipalityNameTokens] = useState<Set<string>>(new Set())
  const [dateFrom, setDateFrom] = useState(initialFilters.dateFrom)
  const [dateTo, setDateTo] = useState(initialFilters.dateTo)
  const [minAmount, setMinAmount] = useState(initialFilters.minAmount)
  const [sort, setSort] = useState<ContractSort>('date_desc')
  const [organizationKeys, setOrganizationKeys] = useState<string[]>(initialFilters.organizationKeys)
  const [regionKey, setRegionKey] = useState(initialFilters.regionKey)
  const [municipalityKey, setMunicipalityKey] = useState(initialFilters.municipalityKey)
  const [page, setPage] = useState(1)
  const pageSize = 50

  useEffect(() => {
    setQ(initialFilters.q)
    setProcedure(initialFilters.procedure)
    setCpv('')
    setDateFrom(initialFilters.dateFrom)
    setDateTo(initialFilters.dateTo)
    setMinAmount(initialFilters.minAmount)
    setOrganizationKeys(initialFilters.organizationKeys)
    setRegionKey(initialFilters.regionKey)
    setMunicipalityKey(initialFilters.municipalityKey)
    setPage(1)
    setSelectedContract(null)
    setOpeningContractId(null)
  }, [initialFilters])

  useEffect(() => {
    let cancelled = false
    const controller = new AbortController()
    const loadCpv = async () => {
      try {
        const rows: CpvFilterRow[] = []
        const batchSize = 1000
        for (let offset = 0; ; offset += batchSize) {
          const { data, error } = await supabase
            .from('cpv')
            .select('cpv_key, cpv_value, procurement_id')
            .order('id')
            .range(offset, offset + batchSize - 1)
            .abortSignal(controller.signal)
          if (error) throw error
          rows.push(...(data ?? []))
          if ((data ?? []).length < batchSize) break
        }
        if (!cancelled) setCpvIndex(buildCpvFilterIndex(rows))
      } catch (error) {
        if (!cancelled) {
          console.error('Failed to load CPV options', error)
          setCpvFailed(true)
        }
      } finally {
        if (!cancelled) setCpvLoading(false)
      }
    }
    void loadCpv()
    return () => { cancelled = true; controller.abort() }
  }, [])

  useEffect(() => {
    let cancelled = false
    const loadProcedures = async () => {
      const { data, error } = await supabase
        .from('procurement')
        .select('procedure_type_value')
        .not('procedure_type_value', 'is', null)
        .limit(5000)
      if (cancelled || error) return
      const vals = Array.from(new Set(((data ?? []) as Array<{ procedure_type_value: string | null }>)
        .map((r) => clean(r.procedure_type_value))
        .filter(Boolean)))
      setProcedureOptions(vals.sort((a, b) => a.localeCompare(b, 'el')))
    }
    loadProcedures()
    return () => { cancelled = true }
  }, [])

  useEffect(() => {
    let cancelled = false
    const loadMunicipalityNames = async () => {
      const { data, error } = await supabase
        .from('municipality_normalized_name')
        .select('municipality_normalized_value')
        .not('municipality_normalized_value', 'is', null)
        .limit(5000)
      if (cancelled || error) return
      const tokens = new Set<string>()
      for (const row of (data ?? []) as Array<{ municipality_normalized_value: string | null }>) {
        const v = clean(row.municipality_normalized_value)
        if (!v) continue
        tokens.add(normalizeMunicipalityToken(v))
      }
      setMunicipalityNameTokens(tokens)
    }
    loadMunicipalityNames()
    return () => { cancelled = true }
  }, [])

  useEffect(() => {
    let cancelled = false
    const controller = new AbortController()
    setLoading(true)
    setLoadFailed(false)
    const loadPage = async () => {
      try {
        const baseRows = hasScopedSource
          ? organizationKeys.length
            ? await loadOrganizationScopedRows(organizationKeys, dateFrom, dateTo)
            : regionKey
              ? await loadRegionScopedRows(regionKey, dateFrom, dateTo)
              : await loadMunicipalityScopedRows(municipalityKey, dateFrom, dateTo)
          : await loadContractsPageRows({ dateFrom, dateTo })

        if (cancelled) return
        const loadedRows = await attachContractDescriptions(baseRows, controller.signal)

        if (cancelled) return
        setSourceRows(loadedRows)
        setLoading(false)
      } catch (error) {
        if (cancelled) return
        console.error('Failed to load contracts', error)
        setSourceRows([])
        setLoadFailed(true)
        setLoading(false)
      }
    }
    loadPage()
    return () => { cancelled = true; controller.abort() }
  }, [dateFrom, dateTo, organizationKeys, regionKey, municipalityKey, hasScopedSource])

  const cpvOptions = useMemo(() => [...cpvIndex].map(([value, { label }]) => ({ value, label: label === value ? value : `${value} · ${cpvLabel(value, label.slice(value.length + 3))}` }))
    .sort((a, b) => a.value.localeCompare(b.value)), [cpvIndex, cpvLabel])

  const filteredRows = useMemo(() => {
    const min = minAmount ? Number(minAmount) : null
    const searchedRows = filterContractRowsByQuery(sourceRows, q)
      .filter((row) => !procedure || clean(row.procedure_type_value) === procedure)
      .filter((row) => matchesContractCpv(row.id, cpv, cpvIndex))
      .filter((row) => {
        if (min == null || !Number.isFinite(min)) return true
        return Number(row.amount_without_vat ?? 0) >= min
      })
    return sortContractRows(searchedRows, sort)
  }, [sourceRows, q, procedure, minAmount, sort, cpv, cpvIndex])

  const amountSummary = useMemo(() => summarizeContractAmounts(filteredRows), [filteredRows])
  const totalCount = filteredRows.length
  const rows = useMemo(() => {
    const pageStart = Math.max((page - 1) * pageSize, 0)
    return filteredRows.slice(pageStart, pageStart + pageSize)
  }, [filteredRows, page])

  const totalPages = useMemo(() => Math.max(1, Math.ceil(totalCount / pageSize)), [totalCount])

  const downloadContractPdf = async (contract: ContractModalContract) => {
    await downloadContractDocument(contract)
  }

  const openContractModal = async (row: ContractRow) => {
    setOpeningContractId(row.id)
    try {
      setSelectedContract(await loadContractModal(row))
    } catch (error) {
      console.error('Failed to load contract details', error)
    } finally {
      setOpeningContractId(null)
    }
  }

  return (
    <div className={`contracts-page${selectedContract ? ' contracts-page--modal-open' : ''}`}>
      <ComponentTag name="ContractsPage" />
      <PageSections page="/contracts">
        <PageSection id="summary"><header className="contracts-header contracts-header--amount-summary section-rule">
        <div>
          <div className="eyebrow">{p('searchHeading')}</div>
          <h1>{p('allContracts')}</h1>
          <p>
            {loading
              ? t('common:loading')
              : loadFailed
                ? p('contractsLoadFailed')
                : p('resultsPeriod', { count: totalCount, period: periodLabel(dateFrom, dateTo) })}
          </p>
        </div>
        <AmountSummary
          {...amountSummary}
          loading={loading}
          loadFailed={loadFailed}
          ariaLabel={p('contractsTotal')}
        />
      </header></PageSection>

      <PageSection id="filters"><section className="contracts-filters contracts-filters--cpv section-rule">
        <input
          className="contracts-filter contracts-filter--search"
          value={q}
          maxLength={MAX_SEARCH_QUERY_LENGTH}
          onChange={(e) => { setQ(e.target.value); setPage(1) }}
          placeholder={p('searchExample', { example: 'πυροπροστασία | πυρόσβεση' })}
          title={p('searchHelp')}
        />
        <SearchableSelectFilter
          className="contracts-filter--cpv"
          options={cpvOptions}
          value={cpv}
          onChange={(value) => { setCpv(value); setPage(1) }}
          loading={cpvLoading}
          failed={cpvFailed}
          label="CPV"
          allLabel={p('allCpv')}
          loadingLabel={p('loadingCpv')}
          failedLabel={p('cpvFailed')}
          emptyLabel={p('cpvEmpty')}
        />
        <select
          className="contracts-filter contracts-filter--procedure"
          value={procedure}
          onChange={(e) => { setProcedure(e.target.value); setPage(1) }}
        >
          <option value="">{p('allProcedures')}</option>
          {procedureOptions.map((value) => <option key={value} value={value}>{category(value)}</option>)}
        </select>
        <input
          className="contracts-filter contracts-filter--date contracts-filter--date-from"
          aria-label={p('dateFrom')}
          value={dateFrom}
          onChange={(e) => { setDateFrom(e.target.value); setPage(1) }}
          type="date"
        />
        <input
          className="contracts-filter contracts-filter--date contracts-filter--date-to"
          aria-label={p('dateTo')}
          value={dateTo}
          onChange={(e) => { setDateTo(e.target.value); setPage(1) }}
          type="date"
        />
        <input
          className="contracts-filter contracts-filter--amount"
          value={minAmount}
          onChange={(e) => { setMinAmount(e.target.value); setPage(1) }}
          type="number"
          min="0"
          placeholder={p('minimumAmount')}
        />
      </section></PageSection>

      <PageSection id="results"><section className="contracts-table-wrap section-rule">
        <div className="contracts-status-legend" aria-label={p('contractStatusLegend')}>
          <span><i className="contracts-status-legend__swatch contracts-status-legend__swatch--cancelled" />{p('cancelled')}</span>
          <span><i className="contracts-status-legend__swatch contracts-status-legend__swatch--modified" />{p('modified')}</span>
        </div>
        {loading ? (
          <DataLoadingCard variant="table" message={p('loadingContracts')} />
        ) : (
          <>
            <table className="contracts-table">
              <colgroup>
                <col className="contracts-col contracts-col--date" />
                <col className="contracts-col contracts-col--org" />
                <col className="contracts-col contracts-col--title" />
                <col className="contracts-col contracts-col--cpv" />
                <col className="contracts-col contracts-col--beneficiary" />
                <col className="contracts-col contracts-col--procedure" />
                <col className="contracts-col contracts-col--amount" />
                <col className="contracts-col contracts-col--ref" />
              </colgroup>
              <thead>
                <tr>
                  <th>
                    <button
                      type="button"
                      className={`contracts-sort-header${sort.startsWith('date_') ? ' contracts-sort-header--active' : ''}`}
                      onClick={() => {
                        setSort((current) => current === 'date_desc' ? 'date_asc' : 'date_desc')
                        setPage(1)
                      }}
                      aria-label={p('sortDate')}
                    >
                      <span>{p('date')}</span>
                      <span className="contracts-sort-header__icon">
                        {sort.startsWith('date_') ? (sort === 'date_asc' ? '↑' : '↓') : '↕'}
                      </span>
                    </button>
                  </th>
                  <th>{p('organization')}</th>
                  <th>{p('title')}</th>
                  <th>{p('workDescription')}</th>
                  <th>{p('beneficiary')}</th>
                  <th>{p('procedure')}</th>
                  <th>
                    <button
                      type="button"
                      className={`contracts-sort-header${sort.startsWith('amount_') ? ' contracts-sort-header--active' : ''}`}
                      onClick={() => {
                        setSort((current) => current === 'amount_desc' ? 'amount_asc' : 'amount_desc')
                        setPage(1)
                      }}
                      aria-label={p('sortAmountWithoutVat')}
                    >
                      <span>{p('amountWithoutVat')}</span>
                      <span className="contracts-sort-header__icon">
                        {sort.startsWith('amount_') ? (sort === 'amount_asc' ? '↑' : '↓') : '↕'}
                      </span>
                    </button>
                  </th>
                  <th>{p('adam')}</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((r) => {
                  const refNo = clean(r.reference_number)
                  const orgRaw = clean(r.organization_value)
                  const orgToken = normalizeMunicipalityToken(orgRaw)
                  const orgDisplay = municipalityNameTokens.has(orgToken) && !orgToken.startsWith('ΔΗΜΟΣ ')
                    ? `ΔΗΜΟΣ ${orgRaw}`
                    : (orgRaw || '—')
                  return (
                    <tr
                      key={r.id}
                      className={r.cancelled ? 'contracts-row--cancelled' : r.is_modified ? 'contracts-row--modified' : undefined}
                    >
                      <td data-label={p('date')}>{format.date(r.contract_signed_date)}</td>
                      <td data-label={p('organization')}>{organizationText(orgDisplay)}</td>
                      <td data-label={p('title')}>
                        <button
                          type="button"
                          className="contracts-title-button"
                          lang="el"
                          onClick={() => { void openContractModal(r) }}
                          disabled={openingContractId === r.id}
                        >
                          {clean(r.title) || '—'}
                        </button>
                      </td>
                      <td data-label={p('workDescription')}>{truncateWords(description(clean(r.cpv_value)), 10)}</td>
                      <td data-label={p('beneficiary')}>
                        <BeneficiaryLink
                          name={clean(r.beneficiary_name).toLocaleUpperCase('el-GR') || '—'}
                          gemi={r.beneficiary_gemi}
                          className="beneficiary-link"
                        />
                      </td>
                      <td data-label={p('procedure')}>{category(clean(r.procedure_type_value)) || '—'}</td>
                      <td data-label={p('amountWithoutVat')} className="contracts-amount">{format.currency(r.amount_without_vat, { maximumFractionDigits: 0 })}</td>
                      <td data-label={p('adam')}>{refNo || '—'}</td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
            {loadFailed && (
              <article className="wire-item">
                <h2>{p('contractsRetry')}</h2>
              </article>
            )}
            <div style={{ display: 'flex', gap: '0.75rem', justifyContent: 'flex-end', marginTop: '0.8rem' }}>
              <button onClick={() => setPage((p) => Math.max(1, p - 1))} disabled={page <= 1 || loading}>{p('previous')}</button>
              <span>{p('page', { page, total: totalPages })}</span>
              <button onClick={() => setPage((p) => Math.min(totalPages, p + 1))} disabled={page >= totalPages || loading}>{p('next')}</button>
            </div>
          </>
        )}
      </section></PageSection>
      </PageSections>

      {selectedContract && (
        <ContractModal
          contract={selectedContract}
          onClose={() => setSelectedContract(null)}
          onDownloadPdf={() => downloadContractPdf(selectedContract)}
        />
      )}
    </div>
  )
}
