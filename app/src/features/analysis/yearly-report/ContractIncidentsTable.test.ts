import { createElement } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { describe, expect, it } from 'vitest'
import I18nProvider from '../../../i18n/I18nProvider'
import { getOverviewUi } from '../../../i18n/overview'
import { ContractIncidentsTable, type ContractIncidentCategory } from './ContractIncidentsTable'
import data from './data/contractIncidents2026.generated.json'
import YearlyReport from './YearlyReport'

const categories: ContractIncidentCategory[] = ['1a', '1b', '2a', '2b']
const render = (category: ContractIncidentCategory, language: 'el' | 'en' = 'el') => renderToStaticMarkup(
  createElement(I18nProvider, { language, children: createElement(ContractIncidentsTable, { category }) }),
)

describe('annual-report contract incidents', () => {
  it('publishes each ADAM once and retains exact net values and grouping counts', () => {
    const references = categories.flatMap(code => {
      const category = data.categories[code]
      expect(category.incident_count).toBe(category.rows.length)
      expect(category.contract_count).toBe(category.rows.reduce((sum, row) => sum + row.contracts.length, 0))
      return category.rows.flatMap(row => row.contracts.map(contract => {
        expect(contract.amount_without_vat).toMatch(/^\d+\.\d{2}$/)
        expect(Number(contract.amount_without_vat)).toBeGreaterThanOrEqual(20_000)
        expect(Number(contract.amount_without_vat)).toBeLessThanOrEqual(40_000)
        return contract.adam
      }))
    })
    expect(new Set(references).size).toBe(references.length)
    expect(references).not.toContain('26SYMV018999204')
    expect(references).not.toContain('26SYMV018999218')
    // Earlier postings of the same contract and Δ.Α.Σ.Ε. firewood agreements are excluded (03/12/2026).
    for (const reference of ['26SYMV020063144', '26SYMV019949886', '26SYMV019374335', '26SYMV019700756', '26SYMV019700779',
      '26SYMV019703746', '26SYMV019704142', '26SYMV019705816', '26SYMV019706205']) expect(references).not.toContain(reference)
    expect(references).toContain('26SYMV019858447')
    const corrected = categories.flatMap(code => data.categories[code].rows.flatMap(row => row.contracts))
      .find(contract => contract.adam === '26SYMV019176214')
    expect(corrected?.amount_without_vat).toBe('23880.00')
  })

  it('uses the singular for a single same-day equal-value incident in both languages', () => {
    expect(data.categories['1a'].incident_count).toBe(1)
    const text = (language: 'el' | 'en') => renderToStaticMarkup(
      createElement(I18nProvider, { language, children: createElement(YearlyReport) }),
    ).replace(/<[^>]+>/g, ' ')
    expect(text('el')).toContain('προκύπτει μία περίπτωση όπου ένας φορέας υπογράφει την ίδια ημέρα')
    expect(text('el')).not.toContain('προκύπτουν μία')
    expect(text('en')).toContain('identifies one case in which an authority signs')
    expect(text('en')).not.toMatch(/[\u0370-\u03ff]+ case/)
  })

  it('uses the existing closed disclosure and exactly the requested columns', () => {
    const headers = [
      ['Φορέας', 'Ανάδοχος', 'Ημ/νία υπογραφής', 'Ποσό', 'ΑΔΑΜ'],
      ['Φορέας', 'Ανάδοχος', 'Ημ/νία υπογραφής', 'ΑΔΑΜ (ποσό)'],
      ['Φορέας', 'Ανάδοχος', 'Ποσό', 'ΑΔΑΜ (ημερομηνία)'],
      ['Φορέας', 'Ανάδοχος', 'ΑΔΑΜ (ημερομηνία / ποσό)'],
    ]
    categories.forEach((code, index) => {
      const html = render(code)
      expect(html).toContain(`id="contract-incidents-${code}"`)
      expect(html).toContain('class="yr-table yr-contract-incidents"')
      expect(html).toContain('<summary>Δείτε τις συμβάσεις</summary>')
      expect(html).not.toContain('<caption>')
      expect(html).not.toMatch(/<details[^>]*\bopen(?:=|\s|>)/)
      expect([...html.matchAll(/<th\b[^>]*>(.*?)<\/th>/g)].map(match => match[1])).toEqual(headers[index])
      expect((html.match(/<tbody><tr>|<\/tr><tr>/g) ?? []).length).toBe(data.categories[code].incident_count)
    })
  })

  it('puts all contracts of each incident in one row with their original tooltip titles', () => {
    for (const language of ['el', 'en'] as const) for (const code of categories) {
      const html = render(code, language)
      const renderedRows = [...html.matchAll(/<tbody>([\s\S]*?)<\/tbody>/g)][0][1].split('</tr><tr>')
      data.categories[code].rows.forEach((row, index) => {
        const markup = renderedRows[index]
        expect((markup.match(/\/contract\/attachment\//g) ?? []).length).toBe(row.contracts.length)
        for (const contract of row.contracts) {
          expect(markup).toContain(`/contract/attachment/${contract.adam}`)
          const title = renderToStaticMarkup(createElement('span', { title: contract.title })).match(/title="([^"]*)"/)?.[1] ?? ''
          expect(markup).toContain(`data-contract-title="${title}"`)
          expect(markup).not.toMatch(/<a\b[^>]*\stitle=/)
        }
      })
    }
  })

  it('replaces all four markers immediately after their paragraphs in the Greek report', () => {
    const html = renderToStaticMarkup(createElement(YearlyReport))
    const ids = [...html.matchAll(/id="contract-incidents-(1a|1b|2a|2b)"/g)].map(match => match[1])
    expect(ids).toEqual(categories)
    expect(html).not.toContain('***')
    for (const code of categories) {
      expect(html).toMatch(new RegExp(`</p><details id="contract-incidents-${code}"`))
    }
    const text = html.replace(/<[^>]+>/g, ' ')
    expect(text).toContain('διαφορετικής αξίας μεταξύ τους')
  })

  it('renders the same incidents in English with translated labels and authorities and exact source values', () => {
    const ui = getOverviewUi('en')
    const headers = [
      ['Authority', 'Contractor', 'Date of signature', 'Amount', 'ADAM'],
      ['Authority', 'Contractor', 'Date of signature', 'ADAM (amount)'],
      ['Authority', 'Contractor', 'Amount', 'ADAM (date)'],
      ['Authority', 'Contractor', 'ADAM (date / amount)'],
    ]
    const escape = (value: string) => renderToStaticMarkup(createElement('span', null, value)).slice(6, -7)
    const amount = (value: string) => `${Number(value).toLocaleString('en-GB', { minimumFractionDigits: 2, maximumFractionDigits: 2 })} €`
    const date = (value: string) => `${value.slice(8, 10)}/${value.slice(5, 7)}/${value.slice(0, 4)}`
    const references: string[] = []
    categories.forEach((code, index) => {
      const html = render(code, 'en')
      expect(html).toContain('<summary>See the contracts</summary>')
      expect(html).not.toContain('<caption>')
      expect([...html.matchAll(/<th\b[^>]*>(.*?)<\/th>/g)].map(match => match[1])).toEqual(headers[index])
      const rows = [...html.matchAll(/<tbody>([\s\S]*?)<\/tbody>/g)][0][1].split('</tr><tr>')
      expect(rows).toHaveLength(data.categories[code].incident_count)
      data.categories[code].rows.forEach((row, rowIndex) => {
        const markup = rows[rowIndex]
        expect(ui.organization(row.authority)).not.toBe(row.authority)
        expect(markup).toContain(escape(ui.organization(row.authority)))
        expect(markup).toContain(escape(row.contractor))
        if (row.amount_without_vat !== null) expect(markup).toContain(amount(row.amount_without_vat))
        for (const contract of row.contracts) {
          references.push(contract.adam)
          const entry = markup.match(new RegExp(`<span class="yr-contract-entry">[^]*?${contract.adam}</a>([^]*?)</span>`))?.[1]
          const detail = code === '1a' ? '' : code === '1b' ? ` (${amount(contract.amount_without_vat)})`
            : code === '2a' ? ` (${date(contract.signed_date)})`
              : ` (${date(contract.signed_date)} / ${amount(contract.amount_without_vat)})`
          expect(entry).toBe(detail)
        }
      })
    })
    expect(references).toHaveLength(85)
    expect(new Set(references).size).toBe(references.length)
  })
})
