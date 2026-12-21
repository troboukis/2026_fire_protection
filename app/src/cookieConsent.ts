import { cookieConsentConfig } from './cookieConsentConfig'
import { cookieConsentTranslation } from './i18n/cookieConsentTranslation'
import { logError } from './lib/logger'
import { pagePublished } from './lib/sectionPreferences'
import * as CookieConsent from 'vanilla-cookieconsent'
import 'vanilla-cookieconsent/dist/cookieconsent.css'
import { disableGA, initGA, trackPageView } from './analytics'
import { documentHref, languageFromPath, localizeHref } from './routing/localizedHref'
import type { AppLanguage } from './i18n/languages'

const ANALYTICS_CATEGORY = 'analytics'
let initialization: Promise<void> | null = null
let languageUpdate = Promise.resolve()
let requestedLanguage: AppLanguage = 'el'

export function syncCookieConsentLanguage(language: AppLanguage): Promise<void> {
  requestedLanguage = language
  if (!initialization) return Promise.resolve()
  // Serialise updates and apply the latest URL language after initialisation.
  // Changing copy never accepts categories or restarts the consent instance.
  languageUpdate = languageUpdate.then(async () => {
    await initialization
    const next = requestedLanguage
    await CookieConsent.setLanguage(next)
    localizeCookieConsentLinks(next)
  }).catch(error => { logError('[CookieConsent] language update failed', error) })
  return languageUpdate
}

export function localizeCookieConsentLinks(language: AppLanguage) {
  for (const anchor of document.querySelectorAll<HTMLAnchorElement>('#cc-main a[href], #cc-main a[data-withdrawn-href]')) {
    const href = anchor.getAttribute('href') ?? anchor.dataset.withdrawnHref!
    const base = import.meta.env.BASE_URL.replace(/\/$/, '')
    const appHref = base && href.startsWith(`${base}/`) ? href.slice(base.length) : href
    if (!pagePublished(appHref)) {
      anchor.dataset.withdrawnHref = href
      anchor.removeAttribute('href')
      continue
    }
    const localized = localizeHref(appHref, language)
    if (localized !== appHref || anchor.dataset?.withdrawnHref) {
      anchor.setAttribute('href', documentHref(localized, import.meta.env.BASE_URL))
      if (anchor.dataset) delete anchor.dataset.withdrawnHref
    }
  }
}

function syncGoogleAnalytics(trackCurrentPage: boolean) {
  if (CookieConsent.acceptedCategory(ANALYTICS_CATEGORY)) {
    initGA()
    if (trackCurrentPage) {
      trackPageView(`${window.location.pathname}${window.location.search}`)
    }
    return
  }

  disableGA()
}

export function initCookieConsent() {
  if (initialization) return initialization

  const routePath = window.location.pathname.slice(import.meta.env.BASE_URL.replace(/\/$/, '').length) || '/'

  initialization = CookieConsent.run({
    ...cookieConsentConfig({
      default: languageFromPath(routePath),
      translations: { el: cookieConsentTranslation('el'), en: cookieConsentTranslation('en') },
    }),
    onFirstConsent: () => syncGoogleAnalytics(true),
    onModalReady: () => {
      const pathname = window.location.pathname.slice(import.meta.env.BASE_URL.replace(/\/$/, '').length) || '/'
      localizeCookieConsentLinks(languageFromPath(pathname))
    },
    onConsent: () => syncGoogleAnalytics(false),
    onChange: ({ changedCategories }) => {
      if (changedCategories.includes(ANALYTICS_CATEGORY)) syncGoogleAnalytics(true)
    },
  })

  return initialization
}

export function showCookiePreferences() {
  CookieConsent.showPreferences()
}
