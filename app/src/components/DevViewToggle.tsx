import { DEV_VIEW_AVAILABLE, useDevViewEnabled } from '../lib/devView'
import DevPreferences from './DevPreferences'

export default function DevViewToggle() {
  const [enabled, setEnabled] = useDevViewEnabled()
  if (!DEV_VIEW_AVAILABLE) return null
  return (
    <div className="dev-tools">
      <button
        type="button"
        onClick={() => setEnabled(!enabled)}
        aria-pressed={enabled}
        title="Toggle Dev View"
        style={{
          border: '1px solid #111',
          background: enabled ? '#ffeb3b' : '#f7f5ee',
          color: '#111',
          fontFamily: 'IBM Plex Mono, SFMono-Regular, Menlo, monospace',
          fontSize: '11px',
          lineHeight: 1.2,
          padding: '6px 8px',
          cursor: 'pointer',
        }}
      >
        {enabled ? 'DEV: ON' : 'DEV: OFF'}
      </button>
      {import.meta.env.DEV && <DevPreferences />}
    </div>
  )
}
