import { MathUtils, PerspectiveCamera, Scene, Vector3, WebGLRenderer } from 'three'
import { OrbitControls } from 'three/addons/controls/OrbitControls.js'
import { t } from './interface'
import { loadTerrain, type Case } from './terrain'

const rad = MathUtils.degToRad
const byId = (id: string) => document.getElementById(id)!

export type Layers = Record<'imagery' | 'boundary' | 'dnbr' | 'antinero', boolean>

export async function viewer(
  base: string, data: Case, onLayers: (layers: Layers) => void,
) {
  const canvas = byId('view') as HTMLCanvasElement
  const scene = new Scene()
  const renderer = new WebGLRenderer({ canvas, antialias: true, alpha: false })
  renderer.setClearColor(0x2e414a)
  const { span, focus } = data.grid
  const surface = await loadTerrain(base, data, 'map')
  const {mesh: terrain, heightAt, uniforms} = surface
  scene.add(terrain)
  const camera = new PerspectiveCamera(27, 1, 10, span * 5)
  const orbit = new OrbitControls(camera, canvas)
  orbit.maxPolarAngle = rad(73)
  orbit.minPolarAngle = 0.0001
  orbit.screenSpacePanning = false
  orbit.maxTargetRadius = span * .23
  orbit.rotateSpeed = .52
  orbit.zoomSpeed = 1.12
  orbit.cursor.y = heightAt(0,0)
  const labels = data.places.map(place => {
    const tag = document.createElement('span')
    tag.textContent = place.name
    byId('places').append(tag)
    return { point: new Vector3(place.x, place.y, place.z), tag }
  })

  function behindRidge(point: Vector3) {
    const ray = camera.position.clone().sub(point)
    if (ray.y > data.elevation.max * 3) return false
    const samples = Math.ceil(ray.length() / (span / 512))
    for (let i=1; i<samples; i++) {
      const t = i/samples
      if (point.y + t*ray.y + 35 < heightAt(point.x + t*ray.x, point.z + t*ray.z)) return true
    }
    return false
  }

  const overlays = document.querySelectorAll<HTMLElement>('.brand, #layers, #layer-list, .summary, .navigation, #scale, #sources')
  function drawLabels() {
    const {width, height, left, top} = canvas.getBoundingClientRect()
    const taken = Array.from(overlays, element => {
      const rect = element.getBoundingClientRect()
      return new DOMRect(rect.left-left, rect.top-top, rect.width, rect.height)
    })
    const widths = labels.map(({tag}) => tag.offsetWidth)
    for (const [i, {point, tag}] of labels.entries()) {
      const pos = point.clone().project(camera)
      const x = Math.round((pos.x + 1) * width / 2)
      const y = Math.round((1 - pos.y) * height / 2)
      tag.style.visibility = 'hidden'
      if (Math.abs(pos.z) >= 1 || Math.abs(pos.x) > 1 || Math.abs(pos.y) > 1 || behindRidge(point)) continue
      // Try both sides of each location, keeping names clear of panels and the viewport edges.
      for (const left of [x < width/2, x >= width/2]) {
        const w = widths[i]
        const box = new DOMRect(x - (left ? w+8 : 4), y-8, w+12, 16)
        if (box.left < 10 || box.right > width-10 || box.top < 10 || box.bottom > height-10) continue
        if (taken.some(b => box.left < b.right+5 && box.right > b.left-5 &&
            box.top < b.bottom+4 && box.bottom > b.top-4)) continue
        tag.classList.toggle('left', left)
        tag.style.transform = `translate(${left ? x-w : x}px,${y}px)`
        tag.style.visibility = 'visible'
        taken.push(box)
        break
      }
    }
  }

  function draw() {
    frame = 0
    const distance = orbit.getDistance()
    uniforms.eyeDistance.value = distance
    const mpp = 2 * distance * Math.tan(rad(camera.fov / 2)) / canvas.clientHeight
    if (uniforms.antinero.value) {
      surface.works?.update(orbit.target, mpp, canvas.clientWidth, canvas.clientHeight)
    }
    renderer.render(scene, camera)
    drawLabels()
    byId('dial').style.setProperty('--bearing', `${orbit.getAzimuthalAngle()}rad`)
    const flat = orbit.getPolarAngle() < .01
    const tilt = byId('tilt')
    tilt.textContent = flat ? '3D' : '2D'
    tilt.title = flat ? t.tilt : t.above
    tilt.setAttribute('aria-label', tilt.title)
    const ideal = Math.min(105, canvas.clientWidth * .14) * mpp
    const step = 10 ** Math.floor(Math.log10(ideal))
    const units = step * (ideal / step >= 5 ? 5 : ideal / step >= 2 ? 2 : 1)
    const bar = byId('scale')
    bar.style.setProperty('--bar-width', `${units/mpp}px`)
    bar.textContent = units >= 1000 ? `${units/1000} km` : `${units} m`
  }
  let frame = 0
  function requestDraw() {
    if (!frame) frame = requestAnimationFrame(draw)
  }
  // Refit an untouched scene after resize, preserving a reader's chosen view.
  let atHome = true
  orbit.addEventListener('change', () => {
    atHome = false
    requestDraw()
  })

  function reset() {
    const portrait = camera.aspect < .85
    const bearing = rad(portrait ? 21 : camera.aspect > 2.1 ? -23 : -13)
    const tilt = rad(portrait ? 42 : 51)
    const right = new Vector3(Math.cos(bearing), 0, -Math.sin(bearing))
    const towardsEye = new Vector3().setFromSphericalCoords(1, tilt, bearing)
    const up = towardsEye.clone().cross(right)
    const forward = new Vector3(Math.sin(bearing), 0, Math.cos(bearing))
    const tangent = Math.tan(rad(camera.fov / 2))
    const hull = data.hull.map(xyz => new Vector3(...xyz))
    orbit.target.set(0, heightAt(0,0), 0)

    // Fit the near and far sides of the burn independently in screen space.
    // Reserve room on the right for the navigation controls on narrow screens.
    const left = .80
    const rightLimit = Math.min(.80, 1 - 2 * Math.min(.22, 60 / canvas.clientWidth))
    const top = portrait ? .68 : .70
    const bottom = portrait ? .54 : .69
    const midpoint = (values: number[]) => (Math.min(...values) + Math.max(...values)) / 2
    let distance = 0
    for (let pass = 0; pass < 4; pass++) {
      const projected = hull.map(point => {
        const offset = point.clone().sub(orbit.target)
        return {x: offset.dot(right), y: offset.dot(up), depth: offset.dot(towardsEye)}
      })
      distance = Math.max(400, ...projected.map(p => {
        const across = Math.abs(p.x) / (camera.aspect * (p.x < 0 ? left : rightLimit))
        const along = Math.abs(p.y) / (p.y < 0 ? bottom : top)
        return p.depth + Math.max(across, along) / tangent
      }))
      if (pass === 3) break
      const dx = midpoint(projected.map(p => p.x / (distance-p.depth))) - (rightLimit-left)*tangent*camera.aspect/2
      const dy = midpoint(projected.map(p => p.y / (distance-p.depth))) - (top-bottom)*tangent/2
      orbit.target.addScaledVector(right, dx*distance)
      orbit.target.addScaledVector(forward, -dy*distance / Math.cos(tilt))
      orbit.target.y = heightAt(orbit.target.x, orbit.target.z)
    }
    orbit.minDistance = Math.min(distance * .6, Math.max(focus * .065, 400))
    orbit.maxDistance = Math.max(distance * 1.16, span * .71)
    camera.position.copy(towardsEye).multiplyScalar(distance).add(orbit.target)
    orbit.update()
    atHome = true
    requestDraw()
  }
  function resize() {
    const {clientWidth: width, clientHeight: h} = canvas
    if (!width || !h) return
    camera.aspect = width / h
    camera.fov = Math.min(32, 54 / camera.aspect)
    camera.updateProjectionMatrix()
    renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2, Math.sqrt(4_000_000/(width*h))))
    renderer.setSize(width, h, false)
    if (atHome) reset()
    else requestDraw()
  }
  resize()
  new ResizeObserver(resize).observe(canvas)
  const panelObserver = new ResizeObserver(requestDraw)
  overlays.forEach(element => panelObserver.observe(element))
  document.fonts.ready.then(requestDraw)
  // Follow the terrain on pan and keep the eye above nearby ridges.
  orbit.addEventListener('change', () => {
    const {target} = orbit
    const ground = heightAt(target.x, target.z)
    const eye = camera.position
    eye.y = Math.max(eye.y + ground - target.y, heightAt(eye.x, eye.z) + 115)
    target.y = ground
    camera.lookAt(target)
  })
  const zoomIn = () => orbit.dollyIn(.78)
  const zoomOut = () => orbit.dollyOut(.78)
  byId('home').onclick = reset
  byId('north').onclick = () => orbit.rotateLeft(orbit.getAzimuthalAngle())
  byId('tilt').onclick = () => orbit.rotateUp(orbit.getPolarAngle() < .01 ? -rad(51) : orbit.getPolarAngle())
  byId('in').onclick = zoomIn
  byId('out').onclick = zoomOut
  canvas.addEventListener('keydown', e => {
    if (e.altKey || e.ctrlKey || e.metaKey) return
    const dx = Number(e.key === 'ArrowRight') - Number(e.key === 'ArrowLeft')
    const dy = Number(e.key === 'ArrowUp') - Number(e.key === 'ArrowDown')
    if (dx || dy) {
      if (e.shiftKey) orbit.pan(-dx * 45, -dy * 45)
      else if (dx) orbit.rotateLeft(rad(dx * 7))
      else orbit.rotateUp(rad(dy * 5))
    } else if (e.key === '+' || e.key === '=') zoomIn()
    else if (e.key === '-') zoomOut()
    else if (e.key === 'Home') reset()
    else return
    e.preventDefault()
  })
  const layers = {
    imagery: uniforms.satellite, boundary: uniforms.perimeter,
    dnbr: uniforms.dnbr, antinero: uniforms.antinero,
  }
  for (const id of Object.keys(layers) as (keyof Layers)[]) {
    const uniform = layers[id]
    const button = byId(id) as HTMLButtonElement
    if (button.hidden) continue
    button.onclick = async () => {
      if ((id === 'dnbr' || id === 'antinero') && !uniform.value) {
        const error = byId('layer-error')
        error.hidden = true
        button.disabled = true
        button.setAttribute('aria-busy', 'true')
        try {
          await surface.prepare(id)
        } catch {
          error.textContent = t.layerError
          error.hidden = false
          return
        } finally {
          button.disabled = false
          button.removeAttribute('aria-busy')
        }
      }
      uniform.value = !uniform.value
      button.setAttribute('aria-checked', String(uniform.value))
      const key = button.getAttribute('aria-controls')
      if (key) byId(key).hidden = !uniform.value
      onLayers({imagery: layers.imagery.value, boundary: layers.boundary.value,
        dnbr: layers.dnbr.value, antinero: layers.antinero.value})
      requestDraw()
    }
  }
  const filters = document.querySelectorAll<HTMLInputElement>('#work-types input')
  filters.forEach((input, i) => {
    input.onchange = () => {
      surface.works?.filter(i, input.checked)
      if (![...filters].some(box => box.checked)) {
        byId('antinero').click()
        filters.forEach((box, j) => {
          box.checked = true
          surface.works?.filter(j, true)
        })
      }
      requestDraw()
    }
  })
  canvas.addEventListener('webglcontextrestored', requestDraw)
  await new Promise<void>(resolve => requestAnimationFrame(() => resolve()))
}
