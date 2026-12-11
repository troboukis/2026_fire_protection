import { useState } from 'react'
import { useLocation } from 'react-router-dom'
import { moveSection, retrySectionPreferences, saveSectionPreferences, useSectionPreferences, useSectionSaveStatus } from '../lib/sectionPreferences'

export default function DevPreferences() {
  const { pathname } = useLocation()
  const page = pathname.replace(/^\/en(?=\/|$)/, '').replace(/\/$/, '') || '/'
  const { pages } = useSectionPreferences()
  const status = useSectionSaveStatus()
  const [draggedId, setDraggedId] = useState<string | null>(null)
  const sections = pages[page] ?? []
  const save = (next: typeof sections) => { void saveSectionPreferences(page, next).catch(() => {}) }
  const move = (from: number, to: number) => save(moveSection(sections, from, to))

  return (
    <details className="dev-preferences">
      <summary>Preferences</summary>
      <div className="dev-preferences__body">
        <p>Show or hide sections. Drag to reorder, or use the arrows.</p>
        <ol>
          {sections.map((section, index) => (
            <li
              key={section.id}
              className={draggedId === section.id ? 'is-dragging' : undefined}
              onDragOver={event => { if (draggedId) event.preventDefault() }}
              onDrop={event => {
                event.preventDefault()
                const from = sections.findIndex(item => item.id === draggedId)
                if (from !== -1) move(from, index)
                setDraggedId(null)
              }}
            >
              <span
                className="dev-preferences__handle"
                draggable
                title={`Drag ${section.label}`}
                aria-hidden="true"
                onDragStart={event => {
                  setDraggedId(section.id)
                  event.dataTransfer.effectAllowed = 'move'
                  event.dataTransfer.setData('text/plain', section.id)
                }}
                onDragEnd={() => setDraggedId(null)}
              >⠿</span>
              <label>
                <input type="checkbox" checked={section.visible} onChange={event => save(sections.map(item => item.id === section.id ? { ...item, visible: event.target.checked } : item))} />
                <span>{section.label}</span>
              </label>
              <button type="button" aria-label={`Move ${section.label} up`} disabled={index === 0} onClick={() => move(index, index - 1)}>↑</button>
              <button type="button" aria-label={`Move ${section.label} down`} disabled={index === sections.length - 1} onClick={() => move(index, index + 1)}>↓</button>
            </li>
          ))}
        </ol>
        {!sections.length && <p>No configurable sections on this page.</p>}
        <p className="dev-preferences__status" role="status" aria-live="polite">
          {status === 'saving' ? 'Saving…' : status === 'error' ? 'Changes could not be saved.' : 'Saved. Include these changes in your next commit and push.'}
        </p>
        {status === 'error' && <button type="button" onClick={() => { void retrySectionPreferences().catch(() => {}) }}>Retry save</button>}
      </div>
    </details>
  )
}
