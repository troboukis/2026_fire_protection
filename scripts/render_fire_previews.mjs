// Run after build_fire_terrain.py with the FireWatch Vite server running.
// Use the actual WebGL viewer and the same camera as the public document.
import { readFile, rename, writeFile } from 'node:fs/promises'
import { existsSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { createRequire } from 'node:module'
import { fileURLToPath } from 'node:url'
import { resolve } from 'node:path'

const root = fileURLToPath(new URL('../', import.meta.url))
const { chromium } = createRequire(resolve(root, '../3DGS/3dmap/package.json'))('playwright-core')
const active = resolve(root, 'app/src/features/fires/terrain.generated.json')
const pending = active + '.tmp'
const staged = existsSync(pending)
const index = JSON.parse(await readFile(staged ? pending : active, 'utf8'))
const base = new URL(process.argv[2] ?? 'http://localhost:5173/')
if (!['localhost', '127.0.0.1'].includes(base.hostname)) throw Error('Use a local FireWatch server')
const browser = await chromium.launch({ channel: 'chrome', headless: true, args: ['--enable-unsafe-swiftshader'] })
const images = []
try {
  const page = await browser.newPage({ viewport: { width: 1200, height: 630 } })
  await page.route('**/*', route => new URL(route.request().url()).origin === base.origin ? route.continue() : route.abort())
  // Serve the shared viewer privately inside this browser. The new URLs do
  // not need to be active while their images are still being prepared.
  const shell = await page.request.get(new URL('fires/west-attica-2026', base).href)
  if (!shell.ok()) throw Error('Cannot load the local viewer')
  const template = await shell.text()
  await page.route('**/fires/preview-*', route => {
    const id = route.request().url().split('preview-').at(-1)
    const body = template.replace(/data-version="[a-f0-9]+"/, `data-version="${index[id].version}"`)
    return route.fulfill({ contentType: 'text/html', body })
  })
  for (const [id, scene] of Object.entries(index)) {
    const prefix = resolve(root, 'app/public/social/fire-' + id + '-' + scene.version)
    const data = JSON.parse(await readFile(resolve(root, 'app/public/fire-terrain', scene.version, 'scene.json'), 'utf8'))
    if (!data.burn.credit.endsWith(' · ' + id)) throw Error('Wrong perimeter for ' + id)
    if (existsSync(prefix + '.webp') && existsSync(prefix + '-thumbnail.webp')) continue
    const response = await page.goto(new URL('fires/preview-' + id, base).href)
    if (!response.ok()) throw Error('Missing document for ' + id)
    await page.addStyleTag({ content: `
      .firewatch-map footer, figure.map > :not(canvas):not(#status) { display:none !important }
      .firewatch-map { grid-template-rows: 1fr !important }
    ` })
    await page.locator('main[aria-busy="false"]').waitFor()
    if (await page.locator('main').getAttribute('data-version') !== scene.version ||
        await page.locator('#status').isVisible()) throw Error('Invalid scene for ' + id)
    await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(() => done()))))
    const png = await page.locator('#view').screenshot()
    for (const [width, suffix, quality] of [[1200, '', 89], [400, '-thumbnail', 82]]) {
      const webp = execFileSync('cwebp', ['-quiet', '-q', String(quality), '-resize', String(width), '0', '-o', '-', '--', '-'], { input: png })
      images.push([prefix + suffix + '.webp', webp])
    }
    console.log(id, scene.version, images.at(-1)[1].length, 'thumbnail bytes')
  }
} finally {
  await browser.close()
}
// Write after capture so dev-server reloads cannot interrupt the renderer.
for (const [path, bytes] of images) await writeFile(path, bytes)
if (staged) await rename(pending, active)
