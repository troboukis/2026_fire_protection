import {
  BufferGeometry, DataTexture, DoubleSide, Float32BufferAttribute, LinearFilter,
  LinearMipmapLinearFilter, Mesh, PlaneGeometry, RedFormat, ShaderMaterial, Vector2,
} from 'three'
import type { Case, loadTerrain } from '../terrain'
import fragmentShader from './surface.glsl?raw'
import floorShader from './floor.glsl?raw'

// Sample the actual triangles, including where the frame crosses a slope.
// MARTINI edges run along grid lines or 45° diagonals. A cut at a grid
// line therefore meets each edge at an integer node, even over long faces.
function sampleMesh(mesh: BufferGeometry, half: Vector2, step: number) {
  const width = 2 * half.x / step + 1
  const height = 2 * half.y / step + 1
  const heights = new Float32Array(width * height)
  const p = mesh.getAttribute('position')
  const faces = mesh.getIndex()!.array
  const col = (i: number) => (p.getX(i) + half.x) / step
  const row = (i: number) => (p.getZ(i) + half.y) / step
  for (let t = 0; t < faces.length; t += 3) {
    const a = faces[t], b = faces[t+1], c = faces[t+2]
    const x = col(a), z = row(a), bx = col(b), bz = row(b), cx = col(c), cz = row(c)
    const left = Math.max(0, Math.min(x, bx, cx))
    const right = Math.min(width-1, Math.max(x, bx, cx))
    const top = Math.max(0, Math.min(z, bz, cz))
    const bottom = Math.min(height-1, Math.max(z, bz, cz))
    if (left > right || top > bottom) continue
    const det = (bx-x)*(cz-z) - (cx-x)*(bz-z)
    const y = p.getY(a), dyB = p.getY(b)-y, dyC = p.getY(c)-y
    for (let j = top; j <= bottom; j++) {
      for (let i = left; i <= right; i++) {
        const u = ((i-x)*(cz-z) - (j-z)*(cx-x)) / det
        const v = ((j-z)*(bx-x) - (i-x)*(bz-z)) / det
        if (u >= 0 && v >= 0 && u+v <= 1) heights[j*width+i] = y + dyB*u + dyC*v
      }
    }
  }
  return { width, height, heights }
}

function scalarTexture(bytes: Uint8Array, width: number, height: number) {
  const texture = new DataTexture(bytes, width, height, RedFormat)
  texture.magFilter = LinearFilter
  texture.minFilter = LinearMipmapLinearFilter
  texture.generateMipmaps = true
  texture.needsUpdate = true
  return texture
}

function lighting(grid: ReturnType<typeof sampleMesh>, step: number, base: number) {
  const {width, height, heights} = grid
  const shade = new Uint8Array(heights.length)
  const silhouette = new Uint8Array(height)
  // Low easterly light. Sweep from east to west, carrying the height
  // of the highest intervening ridge down the light ray to the floor.
  const slope = .42
  const reach = 7000
  for (let j = 0; j < height; j++) {
    let horizon = base
    for (let i = width - 1; i >= 0; i--) {
      const k = j * width + i, y = heights[k]
      let light = 0
      for (const r of [1, 3, 10]) {
        const w = heights[k - Math.min(r, i)], e = heights[k + Math.min(r, width-1-i)]
        const n = heights[k - Math.min(r, j)*width], s = heights[k + Math.min(r, height-1-j)*width]
        const dx = (e-w)/(2*step*r), dz = (s-n)/(2*step*r)
        const diffuse = (slope-dx)/Math.sqrt(1+dx*dx+dz*dz)
        const cavity = Math.max(0, (n+s+e+w-4*y)/(4*step*r))
        light += (diffuse - slope - .85*cavity) * (r === 1 ? .5 : .25)
      }
      const shadow = Math.min(1, Math.max(0, horizon-y)/(step*1.5))
      shade[k] = Math.max(0, Math.min(255, 128 + light*209 - 54*shadow))
      horizon = Math.max(y, horizon) - step*slope
    }
    silhouette[j] = Math.min(255, 255*((horizon-base)/slope+step)/reach)
  }
  return {
    illumination: {value: scalarTexture(shade, width, height)},
    silhouette: {value: scalarTexture(silhouette, 1, height)},
    reach: {value: reach},
  }
}

function sides(grid: ReturnType<typeof sampleMesh>, step: number, half: Vector2, base: number) {
  const {width, height, heights} = grid
  const points: number[] = [], index: number[] = []
  function add(i: number, j: number) {
    const x = i*step-half.x, z = j*step-half.y
    const v = points.length / 3
    points.push(x, base, z, x, heights[j*width+i], z)
    if (v) index.push(v-2, v-1, v, v, v-1, v+1)
  }
  for (let i = 0; i < width; i++) add(i, 0)
  for (let j = 1; j < height; j++) add(width-1, j)
  for (let i = width-2; i >= 0; i--) add(i, height-1)
  for (let j = height-2; j >= 0; j--) add(0, j)
  const geometry = new BufferGeometry()
  geometry.setAttribute('position', new Float32BufferAttribute(points, 3))
  geometry.setIndex(index)
  return new Mesh(geometry, new ShaderMaterial({
    side: DoubleSide, uniforms: {base: {value:base}},
    vertexShader: `
      varying vec3 pos;
      void main() {
        pos = position;
        gl_Position = projectionMatrix * modelViewMatrix * vec4(position,1.);
      }`,
    fragmentShader: `
      varying vec3 pos;
      uniform float base;
      void main() {
        vec3 n = normalize(cross(dFdx(pos),dFdy(pos)));
        float h = (pos.y-base) / -base;
        vec3 color = mix(vec3(.52,.46,.39),vec3(.81,.75,.61),smoothstep(.0,1.6,h));
        color *= .89 + .31*n.x;
        color *= mix(.68,1.,smoothstep(.0,.30,h));
        gl_FragColor = vec4(color,1.);
      }`,
  }))
}

export function relief(data: Case, surface: Awaited<ReturnType<typeof loadTerrain>>) {
  const {mesh, uniforms} = surface
  const step = data.grid.span / (uniforms.stepCount.value - 1)
  // Include the complete event and leave a continuous margin on all four sides.
  const extent = (axis: 0|2) => Math.ceil((Math.max(...data.hull.map(p => Math.abs(p[axis]))) +
    data.grid.focus * .09) / step) * step
  const half = new Vector2(extent(0), extent(2))
  const grid = sampleMesh(mesh.geometry, half, step)
  const base = -data.grid.focus * .022
  const lights = lighting(grid, step, base)
  const shared = { halfExtent: {value: half}, ...lights }
  mesh.material.fragmentShader = fragmentShader
  Object.assign(mesh.material.uniforms, shared)
  const walls = sides(grid, step, half, base)
  const floor = new Mesh(new PlaneGeometry(data.grid.span*6, data.grid.span*6), new ShaderMaterial({
    uniforms: shared,
    vertexShader: `
      varying vec2 ground;
      void main() {
        ground = (modelMatrix * vec4(position,1.)).xz;
        gl_Position = projectionMatrix * modelViewMatrix * vec4(position,1.);
      }`,
    fragmentShader: floorShader,
  }))
  floor.rotation.x = -Math.PI/2
  floor.position.y = base
  const corners = [-1,1].flatMap(x => [-1,1].flatMap(z => {
    const i = x < 0 ? 0 : grid.width-1, j = z < 0 ? 0 : grid.height-1
    return [base,grid.heights[j*grid.width+i]].map(y => [x*half.x,y,z*half.y] as const)
  }))
  return {mesh, walls, floor, half, corners}
}
