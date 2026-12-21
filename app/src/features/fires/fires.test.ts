import { readFileSync, statSync } from 'node:fs'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { fireViewerHtml, viewerTemplate } from '../../../server/fireViewer'
import { getPageMetadata } from '../../seo/pageMetadata'
import { isStandaloneHref, localizeHref } from '../../routing/localizedHref'
import { cookieConsentTranslation } from '../../i18n/cookieConsentTranslation'
import { formatArea } from './presentation'
import { regionalScenes, scenes, sceneById } from './scenes'
import type { Case } from './viewer/terrain'
import { validCatalogue, loadFires, sortFires } from './catalogue'
import { supabase } from '../../lib/supabase'

vi.mock('../../lib/supabase', () => ({ supabase: { from: vi.fn() } }))

const row = { copernicus_id: 1, firedate: '2026-07-31T08:43:00Z', area_ha: '1000.00',
  commune: 'Τοπική Κοινότητα Βιλίων', municipality_normalized_value: 'ΜΑΝΔΡΑΣ - ΕΙΔΥΛΛΙΑΣ' }
const root = '/fires/west-attica-2026'
const html = (path: string, hidden: string[] = []) => fireViewerHtml(
  readFileSync(new URL('../../../' + viewerTemplate(path), import.meta.url), 'utf8'),
  getPageMetadata(path)!, hidden,
)

describe('database wildfire catalogue', () => {
  afterEach(() => vi.useRealTimers())
  it('orders by the fire timestamp in either direction without changing cached rows', () => {
    const earlier = { ...row, copernicus_id: 2, firedate: '2026-07-31T10:00:00+03:00' }
    const latest = { ...row, copernicus_id: 3 }
    const rows = Object.freeze([row, earlier, latest])
    expect(sortFires(rows, { field: 'date', ascending: false })).toEqual([latest, row, earlier])
    expect(sortFires(rows, { field: 'date', ascending: true })).toEqual([earlier, latest, row])
  })
  it('orders by numeric burned area using the published EMS estimate for West Attica', () => {
    const west = { ...row, copernicus_id: 601665, area_ha: '13192' }
    const larger = { ...row, copernicus_id: 2, area_ha: 12000 }
    const smaller = { ...row, copernicus_id: 3, area_ha: '9500' }
    const rows = [west, smaller, larger]
    expect(sortFires(rows, { field: 'area', ascending: false })).toEqual([larger, west, smaller])
    expect(sortFires(rows, { field: 'area', ascending: true })).toEqual([smaller, west, larger])
  })
  it('uses the inclusive hectare threshold before rounding and rejects broken or duplicate rows', () => {
    expect(validCatalogue([row])).toBe(true)
    expect(validCatalogue([{ ...row, area_ha: 999.999 }])).toBe(false)
    expect(validCatalogue([{ ...row, firedate: 'bad' }])).toBe(false)
    expect(validCatalogue([row, row])).toBe(false)
    expect(formatArea(1000, 'el')).toBe('10.000 στρ.')
    expect(formatArea(1000, 'en')).toBe('1,000 ha')
    expect(formatArea(11348.686257, 'el')).toBe('113.487 στρ.')
  })
  it('reads compact database fields and reuses only complete responses for one day', async () => {
    vi.useFakeTimers()
    const result = { data: [row], count: 1, error: null }
    const query = {
      select: vi.fn().mockReturnThis(), eq: vi.fn().mockReturnThis(), gte: vi.fn().mockReturnThis(),
      order: vi.fn().mockReturnThis(), range: vi.fn().mockReturnThis(),
      abortSignal: vi.fn().mockResolvedValueOnce({ data: [], count: 1, error: null }).mockResolvedValue(result),
    }
    vi.mocked(supabase.from).mockReturnValue(query as unknown as ReturnType<typeof supabase.from>)
    const read = () => loadFires(new AbortController().signal)
    await expect(read()).rejects.toThrow('Incomplete')
    expect(await read()).toEqual([row])
    expect(supabase.from).toHaveBeenCalledWith('copernicus')
    expect(query.select.mock.calls[0][0]).not.toMatch(/shape|centroid|bbox/)
    expect(query.gte).toHaveBeenCalledWith('area_ha', 1000)
    vi.advanceTimersByTime(23 * 3600000)
    expect(await read()).toEqual([row])
    expect(query.select).toHaveBeenCalledTimes(2)
    vi.advanceTimersByTime(3600000)
    expect(await read()).toEqual([row])
    expect(query.select).toHaveBeenCalledTimes(3)
  })
})

describe('standalone wildfire pages', () => {
  it('uses a distinct preview and version for each fire', () => {
    expect(scenes.length).toBe(23)
    expect(sceneById.size).toBe(scenes.length)
    expect(new Set(scenes.map(scene => scene.version)).size).toBe(scenes.length)
    expect(new Set(scenes.map(scene => scene.thumbnail)).size).toBe(scenes.length)
  })

  it.each(regionalScenes)('serves the matching terrain, coverage and bilingual views for $id', scene => {
    const dir = new URL('../../../public/fire-terrain/' + scene.version + '/', import.meta.url)
    const data = JSON.parse(readFileSync(new URL('scene.json', dir), 'utf8')) as Case
    expect(data.burn.credit.endsWith(String(scene.id))).toBe(true)
    expect(data.burn.source).toBe('Copernicus EFFIS')
    expect(data.burn.areaHa).toBeGreaterThanOrEqual(1000)
    expect(data.satellite.date < data.start).toBe(true)
    expect(data.start.startsWith(String(scene.year))).toBe(true)
    expect(data.hull.length).toBeGreaterThan(2)
    expect(data.places.length).toBeGreaterThan(0)
    const files = ['ground.bin.gz', 'terrain.bin.gz', 'burn.png', 'detail.webp', 'context.webp', 'shade.webp', 'satellite.jpg', 'boundary.jpg']
    if (data.satellite.detailSize! > 2048) files.push('detail-mobile.webp')
    for (const file of files) expect(statSync(new URL(file, dir)).size).toBeGreaterThan(0)
    for (const path of [scene.thumbnail, scene.image]) {
      const bytes = readFileSync(new URL('../../../public' + path, import.meta.url))
      expect(bytes.toString('ascii', 8, 12)).toBe('WEBP')
      if (path === scene.thumbnail) expect(bytes.length).toBeLessThan(30_000)
    }
    for (const language of ['el', 'en'] as const) {
      const path = localizeHref(scene.path, language)
      const model = html(path)
      const map = html(path + '/map')
      for (const page of [model, map]) {
        expect(page).toContain(`<h1>${scene.title[language]}</h1>`)
        expect(page).toContain(`data-version="${scene.version}"`)
        expect(page).toContain(`data-preview="${scene.image}"`)
        expect(page).toContain('data-product="EFFIS"')
        expect(page).not.toMatch(/{{|west-attica|EMSR909|data-destination/)
      }
      expect(model).toContain(`href="${path}/map"`)
      expect(map).toContain(`data-back href="${path}"`)
      expect(html(path, [scene.path + '/map'])).not.toContain(`href="${path}/map"`)
      expect(html(path + '/map', [scene.path])).toContain(`data-back href="${localizeHref('/fires', language)}"`)
    }
  })

  it.each(['', '/en'])('keeps the legal footer and cookie dialog in the current language in %s', prefix => {
    const language = prefix ? 'en' : 'el'
    for (const path of [prefix + root, prefix + root + '/map']) {
      const page = html(path)
      expect(page).toContain(`href="${prefix}/terms">${prefix ? 'Terms of use' : 'Όροι χρήσης'}</a>`)
      expect(page).toContain(`href="${prefix}/privacy" id="privacy-link">${prefix ? 'Privacy' : 'Απόρρητο'} &amp; cookies</a>`)
      expect(page).toContain(`aria-haspopup="dialog">${prefix ? 'Cookie settings' : 'Ρυθμίσεις cookies'}</button>`)
      const withdrawn = html(path, ['/terms', '/privacy'])
      expect(withdrawn).not.toMatch(/href="(?:\/en)?\/(terms|privacy)"|id="privacy-link"/)
      expect(withdrawn).toContain('id="cookie-preferences"')
    }
    const dialog = cookieConsentTranslation(language).preferencesModal
    expect(JSON.stringify(dialog.sections)).not.toContain('{{v0}}')
    expect(dialog.sections?.at(-1)?.description).toContain(`href="${prefix}/privacy"`)
    expect(JSON.stringify(cookieConsentTranslation(language, false))).not.toContain('href=')
  })

  it.each(['', '/en'])('links each view and its return destination in %s', prefix => {
    const path = prefix + root
    expect(isStandaloneHref(path + '/map?layer=1')).toBe(true)
    expect(localizeHref(root + '/map?q=1&q=2#view', 'en')).toBe('/en' + root + '/map?q=1&q=2#view')
    const model = html(path)
    expect(model).toContain('data-back href="' + prefix + '/fires"')
    expect(model).toContain('href="' + path + '/map"')
    expect(html(path + '/map')).toContain('data-back href="' + path + '"')
    expect(model).toContain(prefix ? '← Back' : '← Επιστροφή')
    expect(model).not.toMatch(/{{|data-destination|src="[^"]*main.tsx/)
    expect(html(path, [root + '/map'])).not.toContain('href="' + path + '/map"')
  })
  it('serves complete previews from the same site', () => {
    for (const size of ['model', 'thumbnail']) {
      const file = readFileSync(new URL('../../../public/social/west-attica-' + size + '.webp', import.meta.url))
      expect(file.toString('ascii', 8, 12)).toBe('WEBP')
      if (size === 'thumbnail') expect(file.byteLength).toBeLessThan(30_000)
    }
  })
})
