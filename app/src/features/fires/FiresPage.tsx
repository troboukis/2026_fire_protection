import { useEffect, useLayoutEffect, useState } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
import PageSections, { PageSection } from '../../components/PageSections'
import { useAppI18n } from '../../i18n/useAppI18n'
import { translatedOrganizationName } from '../../i18n/organizationNames'
import { useSectionPreferences } from '../../lib/sectionPreferences'
import { isFireViewer, isPagePublished } from '../../routing/localizedHref'
import { sceneById, westAtticaId } from './scenes'
import { LocalizedLink } from '../../routing/LocalizedLink'
import greek from '../../i18n/catalogs/firePlaces.el.json'
import english from '../../i18n/catalogs/firePlaces.en.json'
import { fireEstimate, loadFires, sortFires, type Fire } from './catalogue'
import { fireSortSearch, readFireSort } from './navigation'
import { formatArea, messages } from './presentation'
import './fires.css'

const places = new Map(Object.entries(greek).map(([key, name]) => [name, english[key as keyof typeof english]]))

function WildfireList() {
  const { language, locale, t: translate } = useAppI18n()
  const t = messages[language]
  const { unpublishedPages } = useSectionPreferences()
  const [rows, setRows] = useState<Fire[] | 'error' | null>(null)
  const { search, hash } = useLocation()
  const navigate = useNavigate()
  const sort = readFireSort(search)
  const sortQuery = fireSortSearch(sort)
  const scrollKey = 'fires:scroll' + sortQuery
  const [attempt, retry] = useState(0)
  useEffect(() => {
    const controller = new AbortController()
    const { signal } = controller
    loadFires(signal).then(data => {
      if (!signal.aborted) setRows(data)
    }).catch(() => {
      if (!signal.aborted) setRows('error')
    })
    return () => controller.abort()
  }, [attempt])
  useLayoutEffect(() => {
    if (!Array.isArray(rows)) return
    try {
      const saved = sessionStorage.getItem(scrollKey)
      sessionStorage.removeItem(scrollKey)
      if (!saved || !Number.isFinite(Number(saved))) return
      // History traversal retains the original list referrer, even when it reloads the document.
      const [navigation] = performance.getEntriesByType('navigation') as PerformanceNavigationTiming[]
      const previous = document.referrer && new URL(document.referrer)
      const fromViewer = previous && previous.origin === location.origin &&
        isFireViewer(previous.pathname.slice(import.meta.env.BASE_URL.length - 1))
      if (fromViewer || navigation?.type === 'back_forward') window.scrollTo(0, Number(saved))
    } catch { /* The browser may disable session storage. */ }
  }, [rows, scrollKey])
  const date = new Intl.DateTimeFormat(locale, { day: 'numeric', month: 'long', year: 'numeric', timeZone: 'Europe/Athens' })

  return <>
    <header>
      <h1>{t.fires}</h1>
      <p>{t.intro}</p>
    </header>
    {Array.isArray(rows) && rows.length > 1 && <div className="fires-sort">
      {(['date', 'area'] as const).map(field => {
        const active = sort.field === field
        return <button key={field} type="button" aria-pressed={active}
          onClick={() => navigate({
            search: fireSortSearch({ field, ascending: active && !sort.ascending }, search), hash,
          }, { replace: true, preventScrollReset: true })}>
          {field === 'date' ? translate('procurement:date') : t.burn}
          <span>{active ? (sort.ascending ? '↑' : '↓') : '↕'}</span>
        </button>
      })}
    </div>}
    {rows === null ? <div role="status" aria-label={t.loading} className="fires-loading" /> :
      rows === 'error' ? <p role="alert">{t.error} <button type="button" onClick={() => { setRows(null); retry(n => n + 1) }}>{t.again}</button></p> :
      !rows.length ? <p>{t.none}</p> :
      <ol>{sortFires(rows, sort).map(row => {
        const isWestAttica = row.copernicus_id === westAtticaId
        const scene = sceneById.get(row.copernicus_id)
        const ready = scene && isPagePublished(scene.path, unpublishedPages)
        const estimate = fireEstimate(row)
        const local = row.commune ?? ''
        const municipality = row.municipality_normalized_value ?? ''
        const name = scene?.title?.[language] ?? (language === 'en' ? places.get(local) ?? local : local)
        const region = language === 'en' ? translatedOrganizationName(municipality) ?? municipality : municipality
        const content = <>
          <time dateTime={row.firedate}>{date.format(new Date(row.firedate))}</time>
          <div className="fire-location">
            {ready && <img loading="lazy" decoding="async" width="400" height="210" src={import.meta.env.BASE_URL + scene.thumbnail.slice(1)} alt="" />}
            <div><h2>{isWestAttica ? t.west : name || region || t.unknown}</h2>
              {ready ? <span className="fire-open">{t.open}&nbsp;↗</span> : !isWestAttica && name && region && <small>{region}</small>}
            </div>
          </div>
          <div className="fire-area">
            <strong>{formatArea(estimate.areaHa, language)}</strong>
            <small>{estimate.source}</small>
          </div>
        </>
        return <li key={row.copernicus_id}>{ready
          ? <LocalizedLink className="fires-row" to={scene.path + sortQuery} onClick={event => {
            if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return
            try { sessionStorage.setItem(scrollKey, String(window.scrollY)) } catch { /* Optional scroll restoration. */ }
          }}>{content}</LocalizedLink>
          : <div className="fires-row">{content}</div>}</li>
      })}</ol>}
  </>
}

export default function FiresPage() {
  return <main className="fires-page"><PageSections page="/fires">
    <PageSection id="wildfires"><WildfireList /></PageSection>
  </PageSections></main>
}
