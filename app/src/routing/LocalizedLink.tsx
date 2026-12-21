import { forwardRef } from 'react'
import { Link, NavLink, useLocation, type LinkProps, type NavLinkProps } from 'react-router-dom'
import { useAppI18n } from '../i18n/useAppI18n'
import { usePagePublished } from '../lib/sectionPreferences'
import { isStandaloneHref, localizeTo, stripLanguagePath } from './localizedHref'

const pathnameOf = (to: LinkProps['to']) => typeof to === 'string' ? to.split(/[?#]/, 1)[0] : to.pathname ?? ''

export const LocalizedLink = forwardRef<HTMLAnchorElement, LinkProps & { keepText?: boolean }>(function LocalizedLink({ to, reloadDocument, keepText, ...props }, ref) {
  const { language } = useAppI18n()
  if (!usePagePublished(pathnameOf(to))) return keepText ? <>{props.children}</> : null
  return <Link {...props} ref={ref} to={localizeTo(to, language)} reloadDocument={reloadDocument ?? isStandaloneHref(pathnameOf(to))} />
})

export const LocalizedNavLink = forwardRef<HTMLAnchorElement, NavLinkProps>(function LocalizedNavLink({ to, end, ...props }, ref) {
  const { language } = useAppI18n()
  const location = useLocation()
  if (!usePagePublished(pathnameOf(to))) return null
  const root = stripLanguagePath(pathnameOf(to)) === '/'
  let localized = localizeTo(to, language)
  // /en and /en/ are both valid roots. Match the current spelling so the home
  // tab remains active on either form without being active on nested pages.
  if (root && location.pathname === '/en') {
    localized = typeof localized === 'string' ? localized.replace(/^\/en\//, '/en') : { ...localized, pathname: '/en' }
  }
  return <NavLink {...props} ref={ref} to={localized} end={end ?? root} />
})
