import { Children, Fragment, isValidElement, type ReactNode } from 'react'
import { useSectionPreferences } from '../lib/sectionPreferences'

export function PageSection({ children }: { id: string; children: ReactNode }) {
  return <>{children}</>
}

// Fragments preserve the existing DOM, CSS grid, refs and map sizing. React owns
// reordering through stable keys; no manual DOM movement or hidden mounted maps.
export default function PageSections({ page, children }: { page: string; children: ReactNode }) {
  const { pages } = useSectionPreferences()
  const sections = Children.toArray(children).filter(isValidElement<{ id: string }>)
  const configured = pages[page] ?? []
  const byId = new Map(sections.map(section => [section.props.id, section]))
  const knownIds = new Set(configured.map(section => section.id))
  const ordered = [
    ...configured.filter(section => section.visible).map(section => byId.get(section.id)),
    ...sections.filter(section => !knownIds.has(section.props.id)),
  ]
  return <>{ordered.map(section => section && <Fragment key={section.props.id}>{section}</Fragment>)}</>
}
