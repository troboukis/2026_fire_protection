import { createElement, type ReactNode } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { MemoryRouter } from 'react-router-dom'
import { describe, expect, it, vi } from 'vitest'
import I18nProvider from './I18nProvider'
import type { AppLanguage } from './languages'
import AnalysisPromo from '../features/analysis/catalog/AnalysisPromo'

vi.mock('../config/section-preferences.json', () => ({ default: { version: 1, pages: {}, unpublishedPages: [] } }))
vi.mock('../lib/devView', () => ({ DEV_VIEW_AVAILABLE: false, useDevViewEnabled: () => [false], useDevView: () => ({ enabled: false }) }))
function render(language: AppLanguage) {
  const page = (children: ReactNode) => createElement(I18nProvider, { language, children: createElement(MemoryRouter, {
    initialEntries: [language === 'en' ? '/en/?tag=a%20b&tag=a+b#sources' : '/?tag=a%20b&tag=a+b#sources'],
  }, children) })
  return renderToStaticMarkup(page(createElement(AnalysisPromo)))
}

const hrefs = (html: string) => [...html.matchAll(/<a [^>]*href="([^"]+)"/g)].map(match => match[1])

describe('homepage analysis promo', () => {
  it('shows the featured analysis and the index together, without carousel controls', () => {
    const english = render('en')
    const greek = render('el')

    expect(hrefs(english)).toEqual([
      '/en/analysis',
      '/en/analysis/yearly_report',
      'https://wwfeu.awsassets.panda.org/downloads/anaskopisi2026f2.pdf',
      '/en/analysis/antinero-west-attica',
      '/en/analysis/west-attica-fire-2026/',
    ])
    expect(hrefs(greek)).toEqual([
      '/analysis',
      '/analysis/yearly_report',
      'https://wwfeu.awsassets.panda.org/downloads/anaskopisi2026f2.pdf',
      '/analysis/antinero-west-attica',
      '/analysis/west-attica-fire-2026/',
    ])

    expect(english).toContain('<h2>FireWatch Annual Report 2026</h2>')
    expect(english).toContain('<p>Direct awards, the issue of contract splitting and delays in planning prevention works.</p>')
    expect(english).toContain('Read the report')
    expect(english).toContain('All analyses')
    expect(english).not.toContain('analysis-promo__eyebrow')
    expect(english).toContain('<span class="analysis-promo__meta"><time class="analysis-promo__meta-extra" dateTime="2026-11-21">21 Nov 2026</time></span>')
    expect(english).toContain('<h3>2026 Fire Season Review</h3>')
    expect(english).toContain('<h3>Explore the AntiNERO project contract network</h3>')
    expect(english).toContain('<h3>How did AntiNERO projects affect the major fire in West Attica in 2026?</h3>')
    expect(english).toContain('dateTime="2026-11-03">03 Nov 2026<')
    expect(english).toContain('dateTime="2026-09-14">14 Sept 2026<')
    expect(english).toContain('<span class="analysis-promo__meta"><span>WWF, Flame, FireWatch</span>')
    expect(english).toContain('<span class="analysis-promo__meta"><span>AntiNERO</span><time')
    expect(english).not.toContain('/analysis/statistics')
    expect(english).not.toMatch(/[Α-Ωα-ωΆ-Ώά-ώ]/)

    expect(greek).toContain('<h2>Ετήσια αναφορά FireWatch 2026</h2>')
    expect(greek).toContain('<p>Οι απευθείας αναθέσεις, το ζήτημα με τις κατατμήσεις συμβάσεων, η καθυστέρηση στον προγραμματισμό των προληπτικών έργων.</p>')
    expect(greek).toContain('<span class="analysis-promo__meta"><time class="analysis-promo__meta-extra" dateTime="2026-11-21">21 Νοε 2026</time></span>')
    expect(greek).toContain('Διαβάστε την αναφορά')
    expect(greek).toContain('Όλες οι αναλύσεις')
    expect(greek).toContain('<h3>Ανασκόπηση Αντιπυρικής Περιόδου 2026</h3>')
    expect(greek).toContain('<span class="analysis-promo__meta"><span>WWF, Flame, FireWatch</span>')
    expect(greek).toContain('<span class="analysis-promo__meta"><span>AntiNERO</span><time')
    expect(greek).not.toContain('Αντιπυρική περίοδος 2026')
    expect(greek).toContain('dateTime="2026-09-12"')

    for (const html of [english, greek]) {
      expect((html.match(/<h3>/g) ?? [])).toHaveLength(3)
      expect(html).not.toContain('<button')
      expect(html).not.toContain('aria-roledescription')
      expect(html).not.toContain('<svg')
    }
  })
})
