import { loadCachedHomepageRpc } from '../../lib/homepageRpcCache'
import { westAtticaId } from './scenes'
import westAttica from './westAttica.generated.json'

export type Fire = {
  copernicus_id: number
  firedate: string
  commune: string | null
  municipality_normalized_value: string | null
  area_ha: number | string
}

export type FireSort = { field: 'date' | 'area', ascending: boolean }

export function fireEstimate(row: Fire) {
  return row.copernicus_id === westAtticaId ? westAttica : { areaHa: Number(row.area_ha), source: 'Copernicus EFFIS' }
}

export function sortFires(rows: readonly Fire[], { field, ascending }: FireSort) {
  const direction = ascending ? 1 : -1
  return [...rows].sort((a, b) => {
    const byDate = Date.parse(a.firedate) - Date.parse(b.firedate)
    const difference = field === 'date' ? byDate : fireEstimate(a).areaHa - fireEstimate(b).areaHa
    return direction * difference || -byDate || b.copernicus_id - a.copernicus_id
  })
}

const day = 86_400_000
const minimumHa = 1000
const since = '2024-01-01T00:00:00Z'

export function validCatalogue(value: unknown): value is Fire[] {
  return Array.isArray(value) && value.every(row =>
    row && Number.isSafeInteger(row.copernicus_id) && row.copernicus_id > 0 &&
    typeof row.firedate === 'string' && Date.parse(row.firedate) >= Date.parse(since) &&
    (typeof row.area_ha === 'number' || typeof row.area_ha === 'string') &&
    Number.isFinite(Number(row.area_ha)) && Number(row.area_ha) >= minimumHa &&
    (row.commune === null || typeof row.commune === 'string') &&
    (row.municipality_normalized_value === null || typeof row.municipality_normalized_value === 'string')
  ) && new Set(value.map(row => row.copernicus_id)).size === value.length
}

export function loadFires(signal: AbortSignal) {
  return loadCachedHomepageRpc<Fire[]>('fires:effis:el:2024:1000ha:v1', async () => {
    // The standalone viewers usually have the list in cache and need no DB client.
    const { supabase } = await import('../../lib/supabase')
    signal.throwIfAborted()
    const rows: Fire[] = []
    let total: number | null = null
    do {
      const { data, error, count } = await supabase.from('copernicus')
        .select('copernicus_id,firedate,commune,municipality_normalized_value,area_ha', { count: 'exact' })
        .eq('country', 'EL').gte('firedate', since).gte('area_ha', minimumHa)
        .order('firedate', { ascending: false }).order('copernicus_id', { ascending: false })
        .range(rows.length, rows.length + 249).abortSignal(signal)
      signal.throwIfAborted()
      if (error) throw error
      if (!data || count === null || (!data.length && rows.length < count)) throw Error('Incomplete fire catalogue')
      total ??= count
      rows.push(...data)
      if (total !== count || rows.length > total) throw Error('Fire catalogue changed during pagination')
    } while (rows.length < total)
    if (!validCatalogue(rows)) throw Error('Invalid fire catalogue')
    return rows
  }, { ttlMs: day, staleTtlMs: 7 * day, useStaleOnError: true, validateData: validCatalogue })
}
