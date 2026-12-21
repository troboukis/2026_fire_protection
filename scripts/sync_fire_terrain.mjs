// Import only prepared renderer assets. The catalogue and EFFIS records live in Supabase.
// Run from the repository root with: node scripts/sync_fire_terrain.mjs
import { createHash } from 'node:crypto'
import { execFileSync } from 'node:child_process'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = fileURLToPath(new URL('../', import.meta.url))
const source = resolve(process.argv[2] ?? resolve(root, '../3DGS/3dmap/public/cases/west-attica'))
const manifest = JSON.parse(await readFile(resolve(source, 'manifest.json'), 'utf8'))
const { burn, grid, satellite, elevation, places, hull, start, end, overlays } = manifest
if (burn.source !== 'Copernicus EMS · EMSR909' || burn.featureCount !== 534 || start !== '2026-07-31') {
  throw Error('Check the EMSR909 West Attica selection before importing')
}
const assets = new Map()
for (const name of ['terrain.bin.gz', 'ground.bin.gz', 'context.webp', 'detail.webp', 'shade.webp',
  'burn.png', 'boundary.jpg', 'satellite.jpg', 'dnbr.jpg', 'dnbr.png', 'antinero.jpg', 'antinero.json.gz']) {
  assets.set(name, await readFile(resolve(source, name)))
}
// Same spatial extent and UV coordinates. Only the mobile colour texture is resampled.
assets.set('detail-mobile.webp', execFileSync('cwebp', ['-quiet', '-q', '85', '-resize', '2048', '2048',
  resolve(source, 'detail.webp'), '-o', '-'], { maxBuffer: 8 * 1024 * 1024 }))
// Only rendering metadata and credits, no EFFIS exports or source polygons.
assets.set('scene.json', JSON.stringify({
  start, end, grid: { crs: grid.crs, span: grid.span, focus: grid.focus }, hull, places,
  elevation: { max: elevation.max }, satellite: { date: satellite.date }, burn,
  overlays: { dnbr: overlays.dnbr, antinero: overlays.antinero },
}))
const digest = createHash('sha256')
for (const [file, bytes] of assets) digest.update(file).update(bytes)
const version = digest.digest('hex').slice(0, 16)
const folder = resolve(root, 'app/public/fire-terrain', version)
await mkdir(folder, { recursive: true })
for (const [name, bytes] of assets) await writeFile(resolve(folder, name), bytes)
const config = resolve(root, 'app/src/features/fires/westAttica.generated.json')
await writeFile(config, JSON.stringify({ version, areaHa: burn.areaHa, source: burn.source }, null, 2) + '\n')
console.log('Imported', assets.size, 'rendering assets into', folder)
