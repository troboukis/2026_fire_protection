import { createElement, lazy, Suspense, useState } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { act, create } from 'react-test-renderer'
import { afterEach, describe, expect, it, vi } from 'vitest'
import initialPreferences from '../config/section-preferences.json'
import PageSections, { PageSection } from '../components/PageSections'
import { moveSection, pagePublished, retrySectionPreferences, savePagePublication, saveSectionPreferences } from './sectionPreferences'

// Test behavior against a stable fixture so editing the site's real preferences
// never changes the assertions or turns an intentional visibility choice into a failure.
vi.mock('../config/section-preferences.json', () => ({
  default: {
    version: 1,
    unpublishedPages: [],
    pages: {
      '/': [
        { id: 'analysis-promo', label: 'AnalysisPromo', visible: true },
        { id: 'historical-map', label: 'HistoricalMap', visible: true },
        { id: 'hero', label: 'HeroSection', visible: true },
        { id: 'about', label: 'AboutSection', visible: true },
        { id: 'situation-map', label: 'SituationMap', visible: false },
      ],
      '/media': [{ id: 'articles', label: 'Articles', visible: true }],
    },
  },
}))

afterEach(async () => {
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true }))
  await Promise.all(Object.entries(initialPreferences.pages).map(([page, sections]) => saveSectionPreferences(page, sections)))
  await savePagePublication('/media', true)
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
})

const block = (id: string, text: string) => createElement(PageSection, { id, key: id, children: createElement('section', null, text) })
const home = () => createElement(PageSections, { page: '/', children: [block('analysis-promo', 'Analysis'), block('hero', 'Spending'), block('about', 'About')] })

describe('published section preferences', () => {
  it('keeps publication and section retries independent for the same page', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    const fetch = vi.fn().mockResolvedValueOnce({ ok: false, status: 500 }).mockResolvedValue({ ok: true })
    vi.stubGlobal('fetch', fetch)
    await expect(savePagePublication('/media', false)).rejects.toThrow()
    await saveSectionPreferences('/media', initialPreferences.pages['/media'])
    expect(pagePublished('/en/media/?a=1#test')).toBe(false)
    await retrySectionPreferences()
    expect(JSON.parse(fetch.mock.calls[2][1].body)).toEqual({ page: '/media', published: false })
    await savePagePublication('/media', true)
    expect(pagePublished('/media')).toBe(true)
  })

  it('preserves the original markup without introducing layout wrappers', () => {
    expect(renderToStaticMarkup(home())).toBe('<section>Analysis</section><section>Spending</section><section>About</section>')
  })

  it('hides and reorders sections while retaining hidden entries in the editor configuration', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true }))
    const sections = initialPreferences.pages['/'].map(section => ({ ...section, visible: section.id !== 'hero' }))
    await saveSectionPreferences('/', moveSection(sections, sections.findIndex(section => section.id === 'about'), 0))
    expect(renderToStaticMarkup(home())).toBe('<section>About</section><section>Analysis</section>')
    expect(sections.find(section => section.id === 'hero')).toMatchObject({ visible: false })
  })

  it('keeps state in mounted sections when their order changes', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true }))
    let mounts = 0
    function Stateful() { const [count] = useState(() => ++mounts); return createElement('strong', null, count) }
    const children = [createElement(PageSection, { id: 'hero', key: 'hero', children: createElement(Stateful) }), block('about', 'About')]
    let renderer: ReturnType<typeof create>
    act(() => { renderer = create(createElement(PageSections, { page: '/', children })) })
    const sections = initialPreferences.pages['/']
    await act(async () => { await saveSectionPreferences('/', moveSection(sections, sections.findIndex(section => section.id === 'about'), 0)) })
    expect(mounts).toBe(1)
    expect(renderer!.root.findByType('strong').children).toEqual(['1'])
    act(() => renderer!.unmount())
  })

  it('loads a dormant section only when enabled, supports reordering it, and unmounts it when disabled', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true }))
    const load = vi.fn(async () => ({ default: () => createElement('section', { id: 'situationmap' }, 'Situation map') }))
    const SituationMap = lazy(load)
    const children = [
      block('hero', 'Spending'),
      createElement(PageSection, { id: 'situation-map', key: 'situation-map', children: createElement(Suspense, { fallback: 'Loading' }, createElement(SituationMap)) }),
    ]
    const baseline = initialPreferences.pages['/'].map(section => ({ ...section, visible: section.id !== 'situation-map' }))
    await saveSectionPreferences('/', baseline)
    let renderer: ReturnType<typeof create>
    act(() => { renderer = create(createElement(PageSections, { page: '/', children })) })
    expect(load).not.toHaveBeenCalled()
    const enabled = baseline.map(section => section.id === 'situation-map' ? { ...section, visible: true } : section)
    await act(async () => { await saveSectionPreferences('/', moveSection(enabled, enabled.findIndex(section => section.id === 'situation-map'), 0)) })
    expect(load).toHaveBeenCalledTimes(1)
    expect(renderer!.root.findAllByType('section').map(section => section.props.id)).toEqual(['situationmap', undefined])
    await act(async () => { await saveSectionPreferences('/', baseline) })
    expect(renderer!.root.findAllByType('section')).toHaveLength(1)
    act(() => renderer!.unmount())
  })

  it('serializes rapid saves instead of allowing an older request to win', async () => {
    let release!: () => void
    const first = new Promise<void>(resolve => { release = resolve })
    const fetch = vi.fn().mockImplementationOnce(async () => { await first; return { ok: true } }).mockResolvedValue({ ok: true })
    vi.stubGlobal('fetch', fetch)
    const sections = initialPreferences.pages['/']
    const saving = saveSectionPreferences('/', sections)
    const later = saveSectionPreferences('/', moveSection(sections, 0, 1))
    await vi.waitFor(() => expect(fetch).toHaveBeenCalledTimes(1))
    release()
    await Promise.all([saving, later])
    expect(fetch).toHaveBeenCalledTimes(2)
    expect(JSON.parse(fetch.mock.calls[1][1].body).sections[0].id).toBe('historical-map')
  })

  it('retains failed page edits for retry even when another page saves successfully', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    const fetch = vi.fn().mockResolvedValueOnce({ ok: false, status: 500 }).mockResolvedValue({ ok: true })
    vi.stubGlobal('fetch', fetch)
    await expect(saveSectionPreferences('/', initialPreferences.pages['/'])).rejects.toThrow()
    await saveSectionPreferences('/media', initialPreferences.pages['/media'])
    await retrySectionPreferences()
    expect(fetch).toHaveBeenCalledTimes(3)
    expect(JSON.parse(fetch.mock.calls[2][1].body).page).toBe('/')
  })
})
