import { createElement, type ReactNode } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { MemoryRouter } from 'react-router-dom'
import { describe, expect, it, vi } from 'vitest'
import I18nProvider from './I18nProvider'
import type { AppLanguage } from './languages'
import AnalysisPage from '../features/analysis/catalog/AnalysisPage'
import { fireSeasonReview } from '../features/analysis/catalog/fireSeasonReview'
import { savePagePublication } from '../lib/sectionPreferences'

vi.mock('../config/section-preferences.json', () => ({ default: { version: 1, pages: {}, unpublishedPages: [] } }))
vi.mock('../lib/devView', () => ({ DEV_VIEW_AVAILABLE: false, useDevViewEnabled: () => [false], useDevView: () => ({ enabled: false }) }))
function page(language: AppLanguage, children: ReactNode) {
  return createElement(I18nProvider, { language, children: createElement(MemoryRouter, {
    initialEntries: ['/en/analysis?tag=a%20b&tag=a+b#sources'],
  }, children) })
}

describe('bilingual analysis catalogue', () => {
  it('removes withdrawn analysis cards in both languages and keeps the external PDF', async () => {
    const save = vi.spyOn(globalThis, 'fetch').mockResolvedValue(new Response())
    try {
      await savePagePublication('/analysis/yearly_report', false)
      for (const language of ['el', 'en'] as const) {
        const html = renderToStaticMarkup(page(language, createElement(AnalysisPage)))
        expect(html).not.toContain('yearly_report')
        expect(html).toContain(fireSeasonReview.to)
        expect(html.match(/class="analysis-card section-rule"/g)).toHaveLength(5)
      }
    } finally {
      await savePagePublication('/analysis/yearly_report', true)
      save.mockRestore()
    }
  })

  it('sorts the cards newest first, retains destinations/images/dates and shows the yearly report in both languages', () => {
    const english = renderToStaticMarkup(page('en', createElement(AnalysisPage)))
    const greek = renderToStaticMarkup(page('el', createElement(AnalysisPage)))
    expect((english.match(/class="analysis-card section-rule"/g) ?? [])).toHaveLength(6)
    expect((greek.match(/class="analysis-card section-rule"/g) ?? [])).toHaveLength(6)
    const destinations = ['/en/analysis/yearly_report', '/en/analysis/methodology_guide', 'https://wwfeu.awsassets.panda.org/downloads/anaskopisi2026f2.pdf', '/en/analysis/west-attica-fire-2026/', '/en/analysis/antinero-west-attica', '/en/analysis/statistics']
    for (const [html, hrefs] of [[english, destinations], [greek, destinations.map(href => href.replace(/^\/en\//, '/'))]] as const) {
      const positions = hrefs.map(href => html.indexOf(`href="${href}"`))
      expect(positions.every((position, index) => position >= 0 && (index === 0 || position > positions[index - 1]))).toBe(true)
      expect([...html.matchAll(/dateTime="([^"]+)"/g)].map(match => match[1])).toEqual(['2026-11-21', '2026-11-18', '2026-11-03', '2026-09-14', '2026-09-12'])
    }
    expect(greek).toContain('href="/analysis/yearly_report"')
    expect(english).toContain('<h2>2026 annual report: fire protection spending</h2>')
    expect(greek).toContain('<h2>Ετήσια αναφορά 2026: οι δαπάνες για την πυροπροστασία</h2>')
    expect(english).toContain('dateTime="2026-11-21"')
    expect(english).toContain('2026 Fire Season Review')
    expect(english).toContain('354,000 stremmata')
    expect(english).toContain('3 November 2026')
    expect(english).toContain('dateTime="2026-11-03"')
    expect(greek).toContain('Ανασκόπηση Αντιπυρικής Περιόδου 2026')
    expect(greek).toContain('354.000 στρέμματα')
    expect(greek).toContain('3 Νοεμβρίου 2026')
    expect(greek).toContain('href="/analysis/statistics"')
    expect(english.match(/<img[^>]*src="([^"]+)"/g)).toEqual(greek.match(/<img[^>]*src="([^"]+)"/g))
    expect(fireSeasonReview.title).toBe('Ανασκόπηση Αντιπυρικής Περιόδου 2026')
    expect(fireSeasonReview.publishedAt).toBe('2026-11-03')
    expect(english).toContain('<h2>Methodology guide: how we collect fire protection contracts</h2>')
    expect(english).toContain('dateTime="2026-11-18"')
    expect(english).not.toMatch(/[Α-Ωα-ω]/)
  })
})

