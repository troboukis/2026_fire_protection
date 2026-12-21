import { readFile, rename, writeFile } from 'node:fs/promises'
import { resolve } from 'node:path'
import type { IncomingMessage, ServerResponse } from 'node:http'
import type { Plugin } from 'vite'
import { publicationPath, updatePublication } from '../src/routing/localizedHref'
import { metadataPages } from '../src/seo/pageMetadata'

type Entry = { id: string; label: string; visible: boolean }
type PageUpdate = { page: string; sections: Entry[] } | { page: string; published: boolean }
const pagePaths = new Set(metadataPages.map(page => publicationPath(page.path)))

export function validatePageUpdate(value: unknown): value is PageUpdate {
  if (!value || typeof value !== 'object') return false
  const update = value as PageUpdate
  if ('published' in update) {
    return !('sections' in update) && typeof update.published === 'boolean' && pagePaths.has(update.page)
  }
  const { page, sections } = update
  if (typeof page !== 'string' || !/^\/[a-z0-9_/-]{0,140}$/.test(page) || !Array.isArray(sections) || sections.length > 200) return false
  const seen = new Set<string>()
  return sections.every(section => {
    if (!section || typeof section.id !== 'string' || !/^[a-z0-9][a-z0-9-]{0,79}$/.test(section.id)
      || typeof section.label !== 'string' || !section.label.trim() || section.label.length > 160
      || typeof section.visible !== 'boolean' || seen.has(section.id)) return false
    seen.add(section.id)
    return true
  })
}

export function isLocalPreferencesRequest(req: IncomingMessage): boolean {
  const address = req.socket.remoteAddress
  if (address !== '127.0.0.1' && address !== '::1' && address !== '::ffff:127.0.0.1') return false
  const origin = req.headers.origin
  if (!origin || req.headers['sec-fetch-site'] === 'cross-site') return false
  try { return new URL(origin).host === req.headers.host } catch { return false }
}

export async function writePagePreferences(file: string, update: PageUpdate): Promise<void> {
  const current = JSON.parse(await readFile(file, 'utf8'))
  if (current.version !== 1 || !current.pages || !validatePageUpdate(update)) throw new Error('Invalid preferences')
  if ('published' in update) {
    current.unpublishedPages = updatePublication(current.unpublishedPages, update.page, update.published)
  } else {
    if (!Object.prototype.hasOwnProperty.call(current.pages, update.page)) throw new Error('Unknown page')
    const existing = current.pages[update.page] as Entry[]
    // Only visibility and ordering are editable. A browser cannot invent, rename,
    // or silently remove sections from the repository's catalogue.
    if (existing.length !== update.sections.length || update.sections.some(section => !existing.some(item => item.id === section.id))) throw new Error('Invalid sections')
    const labels = new Map(existing.map(section => [section.id, section.label]))
    current.pages[update.page] = update.sections.map(({ id, visible }) => ({ id, label: labels.get(id), visible }))
  }
  const temporary = `${file}.tmp`
  await writeFile(temporary, `${JSON.stringify(current, null, 2)}\n`, 'utf8')
  await rename(temporary, file)
}

export function sectionPreferences(appRoot: string): Plugin {
  const file = resolve(appRoot, 'src/config/section-preferences.json')
  let writeQueue = Promise.resolve()
  return {
    name: 'section-preferences-dev-editor',
    apply: 'serve',
    configureServer(server) {
      server.middlewares.use((req: IncomingMessage, res: ServerResponse, next) => {
        const pathname = new URL(req.url ?? '/', 'http://localhost').pathname
        if (pathname !== '/__dev/section-preferences' && pathname !== `${server.config.base}__dev/section-preferences`) return next()
        res.setHeader('Content-Type', 'application/json; charset=utf-8')
        res.setHeader('Cache-Control', 'no-store')
        if (req.method !== 'PUT') { res.statusCode = 405; res.end('{}'); return }
        if (!isLocalPreferencesRequest(req)) { res.statusCode = 403; res.end('{}'); return }
        if (req.headers['content-type']?.split(';')[0] !== 'application/json') { res.statusCode = 415; res.end('{}'); return }
        let body = ''
        let tooLarge = false
        req.on('data', chunk => {
          if (tooLarge) return
          body += chunk
          if (Buffer.byteLength(body) > 65536) { tooLarge = true; res.statusCode = 413; res.end('{}') }
        })
        req.on('end', () => {
          if (tooLarge) return
          let update: unknown
          try { update = JSON.parse(body) } catch { res.statusCode = 400; res.end('{}'); return }
          if (!validatePageUpdate(update)) { res.statusCode = 400; res.end('{}'); return }
          const validUpdate = update
          writeQueue = writeQueue.catch(() => {}).then(() => writePagePreferences(file, validUpdate))
          void writeQueue.then(() => res.end('{"saved":true}'), error => {
            server.config.logger.error(`[section preferences] ${String(error)}`)
            res.statusCode = 400
            res.end('{}')
          })
        })
      })
    },
    // Saving is already reflected in React. Do not reload and close the editor.
    handleHotUpdate(context) {
      if (context.file === file) {
        context.modules.forEach(module => context.server.moduleGraph.invalidateModule(module))
        void readFile(file, 'utf8').then(contents => {
          context.server.ws.send({ type: 'custom', event: 'section-preferences-saved', data: JSON.parse(contents) })
        }).catch(error => context.server.config.logger.error(`[section preferences] ${String(error)}`))
        return []
      }
    },
  }
}
