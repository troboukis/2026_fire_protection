import type { CookieConsentConfig } from 'vanilla-cookieconsent'

// The main app and standalone maps share a single consent decision.
export function cookieConsentConfig(language: CookieConsentConfig['language']): CookieConsentConfig {
  return {
    mode: 'opt-in',
    revision: 1,
    cookie: {
      name: 'firewatch_consent',
      path: '/',
      sameSite: 'Lax',
      secure: import.meta.env.PROD,
      expiresAfterDays: 182,
    },
    guiOptions: {
      consentModal: {
        layout: 'box inline',
        position: 'bottom center',
        equalWeightButtons: true,
        flipButtons: false,
      },
      preferencesModal: {
        layout: 'box',
        equalWeightButtons: true,
        flipButtons: false,
      },
    },
    categories: {
      necessary: {
        enabled: true,
        readOnly: true,
      },
      analytics: {
        autoClear: {
          cookies: [
            { name: /^_ga/ },
            { name: '_gid' },
            { name: '_gat' },
          ],
          reloadPage: false,
        },
        services: {
          googleAnalytics: {
            label: 'Google Analytics',
          },
        },
      },
    },
    language,
  }
}
