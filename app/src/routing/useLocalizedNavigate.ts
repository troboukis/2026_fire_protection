import { useCallback } from 'react'
import { useNavigate, type NavigateFunction, type NavigateOptions, type To } from 'react-router-dom'
import { useAppI18n } from '../i18n/useAppI18n'
import { usePagePublished } from '../lib/sectionPreferences'
import { localizeTo } from './localizedHref'

export function useLocalizedNavigate(): NavigateFunction {
  const navigate = useNavigate()
  const { language } = useAppI18n()
  return useCallback(((to: To | number, options?: NavigateOptions) => {
    return typeof to === 'number' ? navigate(to) : navigate(localizeTo(to, language), options)
  }) as NavigateFunction, [navigate, language])
}

// Keep map tooltips available when there is no published profile to open.
export function useOpenMunicipalityProfile() {
  const navigate = useLocalizedNavigate()
  const published = usePagePublished('/municipalities')
  return useCallback((municipalityKey: string | null) => {
    if (!published || !municipalityKey) return false
    navigate(`/municipalities?municipality=${encodeURIComponent(municipalityKey)}`)
    return true
  }, [navigate, published])
}
