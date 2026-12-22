import { readFile, stat } from 'node:fs/promises'
import { join } from 'node:path'
import { createElement } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import SiteFooter from '../src/components/SiteFooter'
import placesEl from '../src/i18n/catalogs/places.el.json'
import placesEn from '../src/i18n/catalogs/places.en.json'
import procurementEl from '../src/i18n/catalogs/procurement.el.json'
import procurementEn from '../src/i18n/catalogs/procurement.en.json'
import { el } from '../src/i18n/locales/el'
import { en } from '../src/i18n/locales/en'
import { translatedOrganizationName } from '../src/i18n/organizationNames'
import { messages } from '../src/features/fires/presentation'
import { scenes } from '../src/features/fires/scenes'
import { fireOrigin } from './fireOrigins'
import { documentHref, isPagePublished, localizeHref, STANDALONE_PATH } from '../src/routing/localizedHref'
import { applyPageMetadata, escapeHtml } from '../src/seo/metadataHtml'
import type { PageMetadata } from '../src/seo/pageMetadata'

export function viewerTemplate(path: string) {
  return path.endsWith('/map') ? 'terrain/map.html' : 'terrain/model.html'
}

// Do not ship links to an incomplete terrain set or a missing preview.
export async function checkFireAssets(appRoot: string, hidden: string[]) {
  const publicDir = join(appRoot, 'public')
  for (const scene of scenes) {
    const model = isPagePublished(scene.path, hidden)
    const map = isPagePublished(scene.path + '/map', hidden)
    if (!model && !map) continue
    const folder = join(publicDir, 'fire-terrain', scene.version)
    const data = JSON.parse(await readFile(join(folder, 'scene.json'), 'utf8'))
    const files = ['ground.bin.gz', 'terrain.bin.gz', 'burn.png', 'detail.webp', 'boundary.jpg', 'satellite.jpg']
    if ((data.satellite.detailSize ?? 4096) > 2048) files.push('detail-mobile.webp')
    if (map) files.push('context.webp', 'shade.webp')
    if (data.overlays?.dnbr) files.push('dnbr.png', 'dnbr.jpg')
    if (map && data.overlays?.antinero) files.push('antinero.json.gz', 'antinero.jpg')
    const paths = files.map(file => join(folder, file))
    paths.push(join(publicDir, scene.image))
    if (model) paths.push(join(publicDir, scene.thumbnail))
    for (const file of paths) {
      const info = await stat(file)
      if (!info.isFile() || !info.size) throw Error('Invalid wildfire asset ' + file)
    }
  }
}

// These are standalone documents. Only their own Vite entry and styles are loaded.
export function fireViewerHtml(template: string, metadata: PageMetadata, hidden: string[], base = '/') {
  const { language, page: { path } } = metadata
  const alternate = language === 'el' ? 'en' : 'el'
  const { terms, privacy, cookiePreferences } = (language === 'el' ? el : en).navigation
  const scene = scenes.find(item => item.path === path.replace(/\/map$/, ''))
  if (!scene) throw Error('Missing fire scene ' + path)
  const places = language === 'el' ? placesEl : placesEn
  const { previous, next } = language === 'el' ? procurementEl : procurementEn
  const isMap = path.endsWith('/map')
  const publishedIds = scenes.filter(item => isPagePublished(item.path, hidden)
    && (!isMap || isPagePublished(item.path + '/map', hidden))).map(item => item.id)
  const origin = fireOrigin(scene.id)
  const name = origin?.municipality_name ?? ''
  const text = {
    ...messages[language], back: places.m_7159784f539f,
    profile: places.m_c72dc07ecd86 + (language === 'el' ? ' ' + name : ' · ' + (translatedOrganizationName(name) ?? name)),
    location: scene.title?.[language] ?? messages[language].west, version: scene.version,
    preview: base + scene.image.slice(1), product: scene.title ? 'EFFIS' : 'EMS',
  }
  const paths: Record<string, string> = {
    home: '/', analysis: STANDALONE_PATH + '/',
    municipality: origin ? `/municipalities?municipality=${encodeURIComponent(origin.municipality_id)}` : '',
    peer: path.endsWith('/map') ? path.slice(0, -4) : path + '/map',
    back: path.endsWith('/map') && isPagePublished(path.slice(0, -4), hidden) ? path.slice(0, -4) : '/fires',
    language: path,
  }
  const footerLink = (path: string, label: string, id?: string) => isPagePublished(path, hidden)
    ? createElement('a', { href: documentHref(localizeHref(path, language), base), id }, label)
    : null
  const footer = renderToStaticMarkup(createElement(SiteFooter, {
    year: new Date().getFullYear(),
    terms: footerLink('/terms', terms),
    privacy: footerLink('/privacy', privacy, 'privacy-link'),
    cookiePreferences,
  }))
  const html = template
    .replace('{{firePager}}', `<div class="news-wire__pager" role="group" aria-label="{{fires}}" data-current="${scene.id}" data-published="${publishedIds.join(',')}">
        <button type="button" class="news-wire__pager-button" id="previous-fire" aria-label="${escapeHtml(previous)}" disabled>‹</button>
        <button type="button" class="news-wire__pager-button" id="next-fire" aria-label="${escapeHtml(next)}" disabled>›</button>
      </div>`)
    .replace('{{placesCredit}}', scene.title
      ? '<p class="notice"><a href="https://www.geonames.org/" target="_blank" rel="noopener">© GeoNames</a> · <a href="https://creativecommons.org/licenses/by/4.0/" target="_blank" rel="noopener">CC BY 4.0</a></p>' : '')
    .replace('{{siteFooter}}', footer)
    .replace(/{{(\w+)}}/g, (_, key: keyof typeof text) => escapeHtml(text[key]))
    .replace(/WWF Greece/g, language === 'el' ? 'WWF Ελλάς' : 'WWF Greece')
    .replace(/FireWatch_logo\.svg/g, language === 'en' ? 'FireWatch_EN_logo.svg' : 'FireWatch_logo.svg')
    .replace(/<a ([^>]*?)data-destination="(\w+)"([^>]*)>([\s\S]*?)<\/a>/g,
      (_, before, key, after, content) => {
        if (key === 'analysis' && scene.title) return ''
        if (!paths[key] || !isPagePublished(paths[key], hidden)) return key === 'home' ? content : ''
        const target = key === 'language' ? alternate : language
        const url = documentHref(localizeHref(paths[key], target), base)
        const link = key === 'language' ? ` lang="${target}" hreflang="${target}"` : ''
        const label = key === 'language' ? (target === 'en' ? 'English' : 'Ελληνικά') : content
        return `<a ${before}href="${escapeHtml(url)}"${after}${link}>${label}</a>`
      })
  return applyPageMetadata(html, metadata)
}
