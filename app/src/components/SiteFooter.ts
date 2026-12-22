import { createElement, type ReactNode } from 'react'

type SiteFooterProps = {
  year: number
  terms: ReactNode
  privacy: ReactNode
  cookiePreferences: string
  onCookiePreferences?: () => void
}

// The app supplies router links. Standalone pages render the same footer to HTML at build time.
export default function SiteFooter({ year, terms, privacy, cookiePreferences, onCookiePreferences }: SiteFooterProps) {
  return createElement('footer', { className: 'site-footer' },
    `© ${year} FireWatch · `,
    createElement('a', { href: 'https://troboukis.gr/', target: '_blank', rel: 'noreferrer' }, 'Thanasis Troboukis'),
    terms && ' · ', terms,
    privacy && ' · ', privacy,
    ' · ', createElement('button', {
      type: 'button', id: 'cookie-preferences', 'aria-haspopup': 'dialog', onClick: onCookiePreferences,
    }, cookiePreferences),
  )
}
