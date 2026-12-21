import { existsSync } from 'node:fs'
import { cp, readFile } from 'node:fs/promises'
import { resolve } from 'node:path'
import type { Plugin } from 'vite'
import { checkFireAssets, fireViewerHtml, viewerTemplate } from './fireViewer'
import { isAppPagePath, isFireViewer, isPagePublished, languageFromPath, STANDALONE_PATH } from '../src/routing/localizedHref'
import { getPageMetadata, metadataDocument, metadataPages } from '../src/seo/pageMetadata'
import { applyPageMetadata, fillStaticFallback, filterStaticLinks, metadataSitemap } from '../src/seo/metadataHtml'

export function standaloneHtml(html: string, navigationScript: string, pathname?: string): string {
  const metadata = pathname ? getPageMetadata(pathname) : null
  const prepared = metadata ? fillStaticFallback(applyPageMetadata(html, metadata), metadata) : html
  return prepared.replace('</body>', `  <script type="module" src="${navigationScript}"></script>\n  </body>`)
}

function withdrawnHtml(pathname: string): string {
  // The editor stays available on React routes, even if the homepage is off.
  // Standalone documents have no matching React route.
  const editor = isAppPagePath(pathname) || /^\/(?:en\/)?reports(?:\/|$)/.test(pathname)
  return `<!doctype html>
    <html lang="${languageFromPath(pathname)}">
      <head>
        <meta charset="utf-8">
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <meta name="robots" content="noindex" data-unpublished>
        <title>404 | FireWatch</title>
      </head>
      <body>
        <div id="root"><h1>404</h1></div>
        ${editor ? '<script type="module" src="/src/main.tsx"></script>' : ''}
      </body>
    </html>`
}

export function previewDocumentUrl(requestUrl: string, base = '/'): string {
  const url = new URL(requestUrl, 'http://localhost')
  const pathname = base === '/' ? url.pathname : url.pathname.slice(base.replace(/\/$/, '').length)
  const document = metadataDocument(pathname)
  if (document) return `${base}${document}${url.search}`
  if (languageFromPath(pathname) === 'en' && (isAppPagePath(pathname) || (/^\/en\/reports(?:\/|$)/.test(pathname) && !/\.[^/]+$/.test(pathname)))) {
    return `${base}en/index.html${url.search}`
  }
  return requestUrl
}

export function localizedPages(appRoot: string): Plugin {
  const publicDir = resolve(appRoot, 'public')
  const standaloneDir = resolve(appRoot, `public${STANDALONE_PATH}`)
  const standaloneIndex = resolve(standaloneDir, 'index.html')
  const navigationEntry = resolve(appRoot, 'src/routing/standaloneNavigation.ts')
  const preferences = resolve(appRoot, 'src/config/section-preferences.json')
  const readUnpublished = async (): Promise<string[]> => JSON.parse(await readFile(preferences, 'utf8')).unpublishedPages
  const pageList = async (unpublished: string[]) => {
    const source = await readFile(resolve(publicDir, 'llms.txt'), 'utf8')
    return source.split('\n').filter(line => {
      const href = line.match(/^- \[.*?\]\(([^)]+)\)/)?.[1]
      return !href || isPagePublished(href, unpublished)
    }).join('\n')
  }
  let unpublished: string[] = []
  let base = '/'
  return {
    name: 'localized-firewatch-pages',
    async config(_config, { command }) {
      if (command !== 'build') return
      unpublished = await readUnpublished()
      // The standalone app includes its own index.html under public/. Exclude
      // this directory from the copy as well as omitting both generated pages.
      if (unpublished.includes(STANDALONE_PATH)) return { build: { copyPublicDir: false } }
    },
    async writeBundle({ dir }) {
      if (!dir || !unpublished.includes(STANDALONE_PATH)) return
      await cp(publicDir, dir, {
        recursive: true,
        filter: source => source !== standaloneDir && source !== resolve(publicDir, 'sitemap.xml') && source !== resolve(publicDir, 'llms.txt'),
      })
    },
    configResolved(config) { base = config.base },
    transformIndexHtml: {
      order: 'post',
      handler(html, context) {
        const metadata = getPageMetadata(context.path.replace(/\/index\.html$/, '/'))
        return metadata ? applyPageMetadata(html, metadata) : html
      },
    },
    configureServer(server) {
      server.middlewares.use(async (req, res, next) => {
        if (!req.url || (req.method !== 'GET' && req.method !== 'HEAD')) return next()
        const url = new URL(req.url, 'http://localhost')
        const pathname = base === '/' ? url.pathname : url.pathname.slice(base.replace(/\/$/, '').length)
        if (/^\/terrain\/(model|map)\.html$/.test(pathname)) {
          res.statusCode = 404
          res.end('404')
          return
        }
        const metadata = getPageMetadata(pathname.replace(/\/index\.html$/, '/'))
        if (!metadata && pathname !== '/sitemap.xml' && pathname !== '/llms.txt') return next()
        try {
          const hidden = await readUnpublished()
          res.setHeader('Cache-Control', 'no-store')
          if (!metadata) {
            const sitemap = pathname === '/sitemap.xml'
            res.setHeader('Content-Type', sitemap ? 'application/xml; charset=utf-8' : 'text/plain; charset=utf-8')
            res.end(sitemap ? metadataSitemap(hidden) : await pageList(hidden))
            return
          }
          res.setHeader('Content-Type', 'text/html; charset=utf-8')
          if (!isPagePublished(metadata.page.path, hidden)) {
            res.statusCode = 404
            res.end(await server.transformIndexHtml('/404.html', withdrawnHtml(pathname)))
            return
          }
          let html: string
          if (isFireViewer(metadata.page.path)) {
            const source = viewerTemplate(metadata.page.path)
            const template = await server.transformIndexHtml('/' + source, await readFile(resolve(appRoot, source), 'utf8'))
            html = fireViewerHtml(template, metadata, hidden, base)
          } else if (metadata.page.path.replace(/\/$/, '') === STANDALONE_PATH) {
            html = standaloneHtml(await readFile(standaloneIndex, 'utf8'), `${base}src/routing/standaloneNavigation.ts`, pathname)
          } else {
            const source = metadata.language === 'el' && metadata.page.sourceEntry ? metadata.page.sourceEntry : 'en/index.html'
            html = applyPageMetadata(await readFile(resolve(appRoot, source), 'utf8'), metadata)
            if (metadata.language === 'en' || !metadata.page.sourceEntry) html = fillStaticFallback(html, metadata, base)
            html = await server.transformIndexHtml(url.pathname, html)
          }
          res.statusCode = 200
          res.end(filterStaticLinks(html, hidden, base))
        } catch (error) { next(error as Error) }
      })
    },
    configurePreviewServer(server) {
      const output = resolve(appRoot, server.config.build.outDir)
      server.middlewares.use((req, res, next) => {
        if (!req.url || (req.method !== 'GET' && req.method !== 'HEAD')) return next()
        const path = new URL(req.url, 'http://localhost').pathname.slice(base.length - 1)
        const file = metadataDocument(path.replace(/\/index\.html$/, '/'))
        // Check the actual build, even if the local preferences have changed since.
        if (file && !existsSync(resolve(output, file))) {
          res.statusCode = 404
          res.end('404')
          return
        }
        req.url = previewDocumentUrl(req.url, base)
        next()
      })
    },
    generateBundle: {
      order: 'post',
      async handler(_options, bundle) {
        await checkFireAssets(appRoot, unpublished)
        const entry = Object.values(bundle).find(item => item.type === 'chunk' && item.facadeModuleId === navigationEntry)
        if (!entry) throw new Error('Standalone language navigation entry is missing')
        const templates = new Map(Object.entries(bundle).flatMap(([file, item]) => item.type === 'asset' && file.endsWith('.html') ? [[file, String(item.source)] as const] : []))
        // Input templates are never public routes of their own.
        delete bundle['terrain/model.html']
        delete bundle['terrain/map.html']
        const standalone = unpublished.includes(STANDALONE_PATH) ? '' : await readFile(standaloneIndex, 'utf8')
        for (const page of metadataPages) for (const language of ['el', 'en'] as const) {
          const pathname = language === 'en' ? `/en${page.path}` : page.path
          const metadata = getPageMetadata(pathname)!
          const fileName = metadataDocument(pathname)!
          if (!isPagePublished(page.path, unpublished)) {
            // Rollup has already emitted the original HTML inputs. Keep their
            // templates for published pages, but never write a withdrawn entry.
            delete bundle[fileName]
            continue
          }
          let html: string
          if (isFireViewer(page.path)) {
            const template = templates.get(viewerTemplate(page.path))
            if (!template) throw new Error('Missing built wildfire viewer')
            html = fireViewerHtml(template, metadata, unpublished, base)
          } else if (page.path.replace(/\/$/, '') === STANDALONE_PATH) {
            html = standaloneHtml(standalone, `${base}${entry.fileName}`, pathname)
          } else {
            const source = language === 'el' && page.sourceEntry ? page.sourceEntry : 'en/index.html'
            const template = templates.get(source)
            if (!template) throw new Error(`Missing built HTML template: ${source}`)
            html = applyPageMetadata(template, metadata)
            if (language === 'en' || !page.sourceEntry) html = fillStaticFallback(html, metadata, base)
          }
          html = filterStaticLinks(html, unpublished, base)
          const existing = bundle[fileName]
          if (existing?.type === 'asset') existing.source = html
          else this.emitFile({ type: 'asset', fileName, source: html })
        }
        this.emitFile({ type: 'asset', fileName: 'sitemap.xml', source: metadataSitemap(unpublished) })
        if (unpublished.length) this.emitFile({ type: 'asset', fileName: 'llms.txt', source: await pageList(unpublished) })
      },
    },
  }
}
