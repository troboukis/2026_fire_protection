import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { IncomingMessage } from 'node:http'
import { afterEach, describe, expect, it } from 'vitest'
import { isLocalPreferencesRequest, validatePageUpdate, writePagePreferences } from '../../server/sectionPreferences'
import { publicationPath, STANDALONE_PATH } from '../routing/localizedHref'
import { publishedPages } from '../routing/publishedUrls.fixture'

const first = { id: 'hero', label: 'HeroSection', visible: true }
const second = { id: 'map', label: 'HistoricalMap', visible: true }
const directories: string[] = []
afterEach(async () => { await Promise.all(directories.splice(0).map(directory => rm(directory, { recursive: true, force: true }))) })

describe('dev-only section preference persistence', () => {
  it('only accepts boolean publication updates for the canonical pages, including the standalone map', () => {
    for (const { path } of publishedPages) expect(validatePageUpdate({ page: publicationPath(path), published: false })).toBe(true)
    for (const page of ['/unknown', '/en/maps', '/maps?q=test', '/reports/statistics', 'https://example.com']) {
      expect(validatePageUpdate({ page, published: true })).toBe(false)
    }
    expect(validatePageUpdate({ page: '/', published: false, sections: [] })).toBe(false)
    expect(validatePageUpdate({ page: '/', published: 'false' })).toBe(false)
  })

  it('unpublishes and restores individual pages without changing their sections or other choices', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'firewatch-pages-'))
    directories.push(directory)
    const file = join(directory, 'preferences.json')
    const original = { version: 1, unpublishedPages: [STANDALONE_PATH], pages: { '/': [second, first] } }
    await writeFile(file, JSON.stringify(original))
    for (const published of [false, false, true]) {
      await writePagePreferences(file, { page: '/', published })
      expect(JSON.parse(await readFile(file, 'utf8'))).toEqual({
        ...original, unpublishedPages: published ? [STANDALONE_PATH] : [STANDALONE_PATH, '/'],
      })
    }
    await writePagePreferences(file, { page: STANDALONE_PATH, published: true })
    expect(JSON.parse(await readFile(file, 'utf8')).unpublishedPages).toEqual([])
  })

  it('rejects invalid paths, duplicate identifiers and malformed visibility', () => {
    expect(validatePageUpdate({ page: '/', sections: [first] })).toBe(true)
    expect(validatePageUpdate({ page: '/analysis/yearly_report', sections: [first] })).toBe(true)
    for (const payload of [
      { page: '../../outside', sections: [first] },
      { page: '/', sections: [first, first] },
      { page: '/', sections: [{ ...first, visible: 'false' }] },
      { page: '/', sections: [{ ...first, id: '../hero' }] },
      { page: '/', sections: [null] },
    ]) expect(validatePageUpdate(payload)).toBe(false)
  })

  it('accepts only local same-origin browser writes', () => {
    const request = (address: string, origin: string, site = 'same-origin') => ({ socket: { remoteAddress: address }, headers: { origin, host: 'localhost:5173', 'sec-fetch-site': site } }) as IncomingMessage
    expect(isLocalPreferencesRequest(request('::1', 'http://localhost:5173'))).toBe(true)
    expect(isLocalPreferencesRequest(request('127.0.0.1', 'https://other.example'))).toBe(false)
    expect(isLocalPreferencesRequest(request('192.168.1.1', 'http://localhost:5173'))).toBe(false)
    expect(isLocalPreferencesRequest(request('::1', 'http://localhost:5173', 'cross-site'))).toBe(false)
  })

  it('atomically persists ordering and visibility while preserving every other page and canonical labels', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'firewatch-preferences-'))
    directories.push(directory)
    const file = join(directory, 'preferences.json')
    const original = { version: 1, pages: { '/': [first, second], '/media': [first] } }
    await writeFile(file, JSON.stringify(original))
    await writePagePreferences(file, { page: '/', sections: [second, { ...first, label: 'Untrusted rename', visible: false }] })
    const saved = JSON.parse(await readFile(file, 'utf8'))
    expect(saved.pages['/']).toEqual([second, { ...first, visible: false }])
    expect(saved.pages['/media']).toEqual(original.pages['/media'])
    await expect(writePagePreferences(file, { page: '/unknown', sections: [] })).rejects.toThrow()
    await expect(writePagePreferences(file, { page: '/', sections: [first] })).rejects.toThrow()
    expect(JSON.parse(await readFile(file, 'utf8'))).toEqual(saved)
  })
})
