import { useEffect, type ReactNode } from 'react'
import { useLocation } from 'react-router-dom'
import I18nProvider from '../i18n/I18nProvider'
import { localizeCookieConsentLinks, syncCookieConsentLanguage } from '../cookieConsent'
import { syncDocumentMetadata } from '../seo/documentMetadata'
import { usePagePublished } from '../lib/sectionPreferences'
import { languageFromPath } from './localizedHref'

export default function RouteLanguageProvider({ children }: { children: ReactNode }) {
  const { pathname } = useLocation()
  const language = languageFromPath(pathname)
  const published = usePagePublished(pathname)
  const privacyPublished = usePagePublished('/privacy')
  useEffect(() => { syncDocumentMetadata(pathname, published) }, [pathname, published])
  useEffect(() => { localizeCookieConsentLinks(language) }, [language, privacyPublished])
  useEffect(() => {
    document.documentElement.lang = language
    void syncCookieConsentLanguage(language)
  }, [language])
  return <I18nProvider language={language}>{children}</I18nProvider>
}
