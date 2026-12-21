import { useSyncExternalStore } from 'react'
import initialPreferences from '../config/section-preferences.json'
import { isPagePublished, updatePublication } from '../routing/localizedHref'

export type SectionPreference = { id: string; label: string; visible: boolean }
export type SectionPreferences = { version: 1; unpublishedPages: string[]; pages: Record<string, SectionPreference[]> }
type PreferenceUpdate = { page: string; sections: SectionPreference[] } | { page: string; published: boolean }
export type SaveStatus = 'saved' | 'saving' | 'error'

let preferences = initialPreferences as SectionPreferences
let status: SaveStatus = 'saved'
const listeners = new Set<() => void>()
let pendingSave = Promise.resolve()
let pendingCount = 0
const unsaved = new Map<string, PreferenceUpdate>()

function emit() { listeners.forEach(listener => listener()) }
function subscribe(listener: () => void) {
  listeners.add(listener)
  return () => { listeners.delete(listener) }
}

export function useSectionPreferences() {
  return useSyncExternalStore(subscribe, () => preferences, () => preferences)
}

export function pagePublished(href: string) {
  return isPagePublished(href, preferences.unpublishedPages)
}

export function usePagePublished(href: string) {
  const snapshot = () => pagePublished(href)
  return useSyncExternalStore(subscribe, snapshot, snapshot)
}

export function useSectionSaveStatus() {
  return useSyncExternalStore(subscribe, () => status, () => status)
}

export function moveSection(sections: SectionPreference[], from: number, to: number) {
  if (from < 0 || to < 0 || from >= sections.length || to >= sections.length) return sections
  const next = [...sections]
  const [section] = next.splice(from, 1)
  next.splice(to, 0, section)
  return next
}

// Every edit is sent serially. A slow earlier request can never overwrite a later edit.
// No localStorage override: the versioned file is also the production source of truth.
export function saveSectionPreferences(page: string, sections: SectionPreference[]): Promise<void> {
  if (!import.meta.env.DEV) return Promise.resolve()
  preferences = { ...preferences, pages: { ...preferences.pages, [page]: sections } }
  return enqueueSave({ page, sections })
}

export function savePagePublication(page: string, published: boolean): Promise<void> {
  if (!import.meta.env.DEV) return Promise.resolve()
  preferences = { ...preferences, unpublishedPages: updatePublication(preferences.unpublishedPages, page, published) }
  return enqueueSave({ page, published })
}

function enqueueSave(update: PreferenceUpdate): Promise<void> {
  const key = 'published' in update ? `publication:${update.page}` : update.page
  unsaved.set(key, update)
  pendingCount += 1
  status = 'saving'
  emit()
  pendingSave = pendingSave.catch(() => {}).then(async () => {
    try {
      const response = await fetch(`${import.meta.env.BASE_URL}__dev/section-preferences`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(update),
      })
      if (!response.ok) throw new Error(`Could not save section preferences (${response.status})`)
      if (unsaved.get(key) === update) unsaved.delete(key)
    } catch (error) {
      console.error('[section preferences]', error)
      throw error
    } finally {
      pendingCount -= 1
      status = pendingCount ? 'saving' : unsaved.size ? 'error' : 'saved'
      emit()
    }
  })
  return pendingSave
}

export function retrySectionPreferences() {
  return Promise.all([...unsaved.values()].map(enqueueSave))
}

if (import.meta.hot) {
  import.meta.hot.on('section-preferences-saved', (next: SectionPreferences) => {
    // Keep rapid local edits intact while synchronizing other open dev tabs.
    if (pendingCount || unsaved.size) return
    preferences = next
    emit()
  })
}
