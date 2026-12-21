import * as CookieConsent from 'vanilla-cookieconsent'
import 'vanilla-cookieconsent/dist/cookieconsent.css'
import '../../../cookieConsent.css'
import { cookieConsentConfig } from '../../../cookieConsentConfig'
import { cookieConsentTranslation } from '../../../i18n/cookieConsentTranslation'
import type { AppLanguage } from '../../../i18n/languages'

let initialization: Promise<void> | undefined

// These pages run no analytics. Load the settings only on an explicit request.
export async function showPreferences(language: AppLanguage, privacyPublished: boolean) {
  initialization ??= CookieConsent.run({
    ...cookieConsentConfig({
      default: language,
      translations: { [language]: cookieConsentTranslation(language, privacyPublished) },
    }),
    autoShow: false,
    hideFromBots: false,
  })
  await initialization
  CookieConsent.showPreferences()
}
