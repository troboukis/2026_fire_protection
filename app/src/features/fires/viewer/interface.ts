import {
  createIcons, ArrowUpRight, Check, ChevronDown, CircleQuestionMark, Info, Layers,
  Maximize, Minimize, Plus, Minus, RotateCcw, X,
} from 'lucide'
import { formatArea, messages } from '../presentation'
import { loadFires } from '../catalogue'
import { fireNeighbours, fireSortSearch, readFireSort } from '../navigation'
import { sceneById } from '../scenes'
import { documentHref, localizeHref } from '../../../routing/localizedHref'
import { LOCALES } from '../../../i18n/languages'
import type { Case } from './terrain'

const language = document.documentElement.lang === 'en' ? 'en' : 'el'
export const t = messages[language]
export const el = (id: string) => document.getElementById(id)!
export const main = document.querySelector('main')!
export const base = import.meta.env.BASE_URL + 'fire-terrain/' + main.dataset.version + '/'
const locale = LOCALES[language]
const wwf = language === 'el' ? 'WWF Ελλάς' : 'WWF Greece'
const date = new Intl.DateTimeFormat(locale, { day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC' })

createIcons({ icons: {
  ArrowUpRight, Check, ChevronDown, CircleQuestionMark, Info, Layers,
  Maximize, Minimize, Plus, Minus, RotateCcw, X,
} })

el('cookie-preferences').addEventListener('click', async () => {
  const privacy = document.querySelector<HTMLAnchorElement>('#privacy-link')
  try {
    const { showPreferences } = await import('./cookiePreferences')
    await showPreferences(language, Boolean(privacy))
  } catch (error) {
    console.error(error)
    if (privacy) location.assign(privacy.href)
  }
})

const alternate = document.querySelector<HTMLAnchorElement>('a[hreflang]')!
alternate.href += location.search + location.hash

const sort = readFireSort(location.search)
const sortQuery = fireSortSearch(sort)
for (const link of document.querySelectorAll<HTMLAnchorElement>('[data-back], .viewer-links .analysis')) {
  link.search = sortQuery
}

async function setupFirePager() {
  const pager = document.querySelector<HTMLElement>('.news-wire__pager')!
  const published = new Set(pager.dataset.published!.split(',').map(Number))
  const rows = await loadFires(new AbortController().signal)
  const neighbours = fireNeighbours(rows, sort, Number(pager.dataset.current), published)
  const suffix = main.classList.contains('cutaway') ? '' : '/map'
  for (const direction of ['previous', 'next'] as const) {
    const id = neighbours[direction]
    const scene = id && sceneById.get(id)
    if (!scene) continue
    const button = el(direction + '-fire') as HTMLButtonElement
    const label = scene.title?.[language] ?? t.west
    const href = documentHref(localizeHref(scene.path + suffix, language), import.meta.env.BASE_URL)
    button.title = label
    button.setAttribute('aria-label', button.getAttribute('aria-label') + ' · ' + label)
    button.onclick = () => location.assign(href + sortQuery)
    button.disabled = false
  }
}
void setupFirePager().catch(error => console.error(error))

// Plain links provide a meaningful destination for direct arrivals and new tabs.
const back = document.querySelector<HTMLAnchorElement>('[data-back]')
if (back && document.referrer && history.length > 1) {
  const previous = new URL(document.referrer)
  if (previous.origin === location.origin && previous.pathname.replace(/\/$/, '') === back.pathname
    && fireSortSearch(readFireSort(previous.search)) === sortQuery) {
    back.onclick = event => {
      if (event.button || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return
      event.preventDefault()
      history.back()
    }
  }
}

export function unavailable(error: unknown) {
  console.error(error)
  main.classList.add('unavailable')
  const preview = new Image()
  preview.src = main.dataset.preview!
  preview.alt = main.querySelector('h1')!.textContent ?? t.fireTitle
  el('status').replaceChildren(preview, t.mapError)
}

export async function readScene() {
  const response = await fetch(base + 'scene.json')
  if (!response.ok) throw Error('Scene unavailable')
  const data: Case = await response.json()
  const { burn, overlays, satellite } = data
  const names: Record<string, string> = {
    'Porto Germeno': t.porto, Vilia: t.vilia, Oinoi: t.oinoi, Alepochori: t.alepochori, Megara: t.megara, Thebes: t.thebes,
  }
  for (const place of data.places) {
    if (place.el) place.name = language === 'el' ? place.el : place.name
    else place.name = names[place.name] ?? place.name
  }
  el('country').textContent = t.country
  // Format the two UTC date endpoints together when supported.
  const dates = date as Intl.DateTimeFormat & { formatRange?(start: Date, end: Date): string }
  const start = new Date(data.start), end = data.end && new Date(data.end)
  el('period').textContent = end ? dates.formatRange?.(start, end) ?? date.format(start) + ' – ' + date.format(end) : date.format(start)
  el('area').textContent = formatArea(burn.areaHa, language)
  el('product').textContent = burn.source
  el('product-link').textContent = burn.source + ' ↗'
  if (new URL(burn.url).protocol === 'https:') el('product-link').setAttribute('href', burn.url)
  el('perimeter-info').textContent = burn.featureCount
    ? t.burnInfo.replace('{{count}}', burn.featureCount.toLocaleString(locale)).replace('{{area}}', formatArea(burn.areaHa, language, 2))
    : t.burn + ' · ' + formatArea(burn.areaHa, language)
  el('credit').textContent = burn.credit
  const when = date.format(new Date(satellite.date))
  el('image-date').textContent = t.before + ' · ' + when
  el('image-info').textContent = t.periodInfo.replace('{{date}}', when) +
    ' Contains modified Copernicus Sentinel data ' + satellite.date.slice(0, 4) + '.'
  el('photo-key').setAttribute('src', base + 'satellite.jpg')
  el('burn-key').setAttribute('src', base + 'boundary.jpg')
  if (overlays && el('analysis-info')) el('analysis-info').hidden = false
  if (overlays?.dnbr) {
    el('dnbr').hidden = el('dnbr-info').hidden = el('dnbr-help').hidden = false
    el('severity-preview').setAttribute('src', base + 'dnbr.jpg')
    const labels = [t.veryLow, t.low, t.medium, t.high, t.veryHigh]
    overlays.dnbr.classes.forEach(({ color }, index) => {
      const item = document.createElement('span')
      item.textContent = labels[index]
      item.style.setProperty('--swatch', color)
      el('severity-key').append(item)
    })
  }
  if (overlays?.antinero && el('antinero')) {
    const { antinero } = overlays
    el('antinero').hidden = el('works-help').hidden = el('works-info').hidden = false
    el('works-preview').setAttribute('src', base + 'antinero.jpg')
    const count = antinero.featureCount.toLocaleString(locale)
    el('work-count').textContent = t.worksCount.replace('{{count}}', count)
    el('works-info').textContent = t.worksInfo.replace('{{count}}', count)
    const labels = [t.sheltered, t.mixed, t.thin, t.station, t.road, t.clearing]
    antinero.categories.forEach(({ color, kind }, index) => {
      const row = document.createElement('label')
      const checkbox = document.createElement('input')
      checkbox.type = 'checkbox'
      checkbox.checked = true
      const key = document.createElement('span')
      key.style.setProperty('--swatch', color)
      key.className = kind
      row.append(key, labels[index], checkbox)
      el('work-types').append(row)
    })
  }
  return data
}

export function attribution(boundary: boolean, satellite: boolean, dnbr: boolean, works = false) {
  el('attribution').textContent = [boundary && main.dataset.product, satellite && 'Sentinel-2', 'GLO-30', dnbr && wwf, works && 'FireWatch']
    .filter(Boolean).join(' · ')
}

const fullscreen = el('fullscreen')
fullscreen.hidden = !document.fullscreenEnabled
fullscreen.onclick = () => document.fullscreenElement ? document.exitFullscreen() : main.requestFullscreen()
document.addEventListener('fullscreenchange', () => {
  fullscreen.title = document.fullscreenElement ? t.exit : t.screen
  fullscreen.setAttribute('aria-label', fullscreen.title)
})

const helpDialog = el('help-dialog') as HTMLDialogElement
const sourcesToggle = el('sources-toggle')
function showSources(open: boolean) {
  el('data-sources').hidden = !open
  sourcesToggle.setAttribute('aria-expanded', String(open))
  helpDialog.scrollTop = 0
}
sourcesToggle.onclick = () => showSources(el('data-sources').hidden)
function openHelp() {
  helpDialog.showModal()
  showSources(true)
}
el('help').onclick = openHelp
el('sources').onclick = openHelp
helpDialog.onclick = event => {
  if (event.target !== helpDialog) return
  const box = helpDialog.getBoundingClientRect()
  if (event.clientX < box.left || event.clientX > box.right || event.clientY < box.top || event.clientY > box.bottom) helpDialog.close()
}
