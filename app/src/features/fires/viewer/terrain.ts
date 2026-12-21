import {
  BufferAttribute, BufferGeometry, Mesh, RedFormat, ShaderMaterial, TextureLoader, Vector3, type Texture,
} from 'three'
import fragmentShader from './surface.glsl?raw'
import { workTextures, type Works } from './works'

export type Case = {
  start: string
  end?: string
  grid: { crs: string, span: number, focus: number }
  hull: [number, number, number][]
  places: { name: string, el?: string, x: number, y: number, z: number }[]
  burn: {
    span: number, source: string, url: string, credit: string, areaHa: number,
    featureCount?: number, resolution: number
  }
  satellite: { date: string, detailSize?: number }
  elevation: { max: number }
  overlays?: {
    dnbr?: { span: number, resolution: number, classes: { label: string, color: string }[] }
    antinero?: Works
  }
}

async function binary(url: string) {
  const response = await fetch(url)
  if (!response.ok) throw new Error('Missing terrain')
  let buffer = await response.arrayBuffer()
  // Hosts may have already applied Content-Encoding: gzip.
  if (new DataView(buffer).getUint16(0) === 0x1f8b) {
    const stream = new Blob([buffer]).stream().pipeThrough(new DecompressionStream('gzip'))
    buffer = await new Response(stream).arrayBuffer()
  }
  return buffer
}

async function unpack(url: string, span: number) {
  const buffer = await binary(url)
  const [size, count] = new Uint32Array(buffer, 0, 2)
  const vertices = new Uint16Array(buffer, 8, count * 3)
  const triangles = new Uint32Array(buffer, 8 + vertices.byteLength + 2 * (count % 2))
  const xyz = new Float32Array(count * 3)
  for (let i = 0; i < xyz.length; i += 3) {
    // X is east, Z is south, Y is surface height. All three are in metres.
    xyz[i] = (vertices[i] / (size - 1) - 0.5) * span
    xyz[i + 1] = (vertices[i + 2] - 4096) / 4
    xyz[i + 2] = (vertices[i + 1] / (size - 1) - 0.5) * span
  }
  const geometry = new BufferGeometry()
  geometry.setAttribute('position', new BufferAttribute(xyz, 3))
  geometry.setIndex(new BufferAttribute(triangles, 1))
  return {geometry, size}
}

export async function loadTerrain(base: string, data: Case, mode: 'map' | 'model') {
  const loader = new TextureLoader()
  async function texture(name: string) {
    const map = await loader.loadAsync(base + name)
    map.flipY = false // both UV and pixel row zero are north
    map.anisotropy = 4
    return map
  }
  // The cutaway computes its own illumination and never samples the regional image.
  const regional = mode === 'map'
  const mobile = matchMedia('(max-width: 760px), (max-height: 610px)').matches
  const [{geometry, size}, context, detail, shade, burn, ground] = await Promise.all([
    unpack(base + 'terrain.bin.gz', data.grid.span), regional ? texture('context.webp') : null,
    texture(mobile && (data.satellite.detailSize ?? 4096) > 2048 ? 'detail-mobile.webp' : 'detail.webp'),
    regional ? texture('shade.webp') : null, texture('burn.png'), binary(base + 'ground.bin.gz'),
  ])
  // Store the two scalar fields at one byte per pixel on the GPU.
  burn.format = RedFormat
  if (shade) shade.format = RedFormat
  const uniforms = {
    outer: {value: context}, inner: {value: detail}, shade: {value: shade}, footprint: {value: burn},
    span: {value: data.grid.span}, burnSpan: {value: data.burn.span}, stepCount: {value: size},
    satellite: {value: true}, perimeter: {value: true}, eyeDistance: {value: 0},
    dnbr: {value: false}, severity: {value: null as Texture | null},
    severitySpan: {value: data.overlays?.dnbr?.span ?? 1},
    antinero: {value: false}, works: {value: null as Texture | null}, workFrame: {value: new Vector3()},
    worksNear: {value: null as Texture | null}, nearFrame: {value: new Vector3()},
  }
  let works: ReturnType<typeof workTextures> | undefined
  async function prepare(layer: 'dnbr' | 'antinero') {
    if (layer === 'dnbr' && !uniforms.severity.value) {
      uniforms.severity.value = await texture('dnbr.png')
    }
    if (layer === 'antinero' && !works && data.overlays?.antinero) {
      works = workTextures(data.overlays.antinero, await binary(base+'antinero.json.gz'))
      uniforms.works.value = works.region.texture
      uniforms.workFrame.value = works.region.frame
      uniforms.worksNear.value = works.detail.texture
      uniforms.nearFrame.value = works.detail.frame
    }
  }
  const material = new ShaderMaterial({
    uniforms,
    vertexShader: `
      varying vec3 point;
      varying float depth;
      void main() {
        point = position;
        vec4 mv = modelViewMatrix * vec4(position, 1.);
        depth = -mv.z;
        gl_Position = projectionMatrix * mv;
      }`,
    fragmentShader,
  })
  const heights = new Int16Array(ground)
  const stride = Math.sqrt(heights.length)
  function heightAt(x: number, z: number) {
    const index = (s: number) => Math.min(stride-1.001, Math.max(0, (s/data.grid.span+.5)*(stride-1)))
    const col = index(x), row = index(z)
    const start = Math.floor(row)*stride + Math.floor(col)
    const along = (i: number) => heights[i] + (col%1)*(heights[i+1]-heights[i])
    return along(start)*(1-row%1) + along(start+stride)*(row%1)
  }
  return { mesh: new Mesh(geometry, material), heightAt, prepare, uniforms, get works() { return works } }
}
