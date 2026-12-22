import { MathUtils, PerspectiveCamera, Scene, Vector3, WebGLRenderer } from 'three'
import { OrbitControls } from 'three/addons/controls/OrbitControls.js'
import { loadTerrain } from '../terrain'
import { relief } from './relief'

import { attribution, base, el, main, readScene, t, unavailable } from '../interface'

const canvas = el('view') as HTMLCanvasElement
const rad = MathUtils.degToRad

function controls(surface: Awaited<ReturnType<typeof loadTerrain>>, redraw: () => void) {
  const toggle = el('layer-toggle'), list = el('layer-list')
  function menu(open: boolean) {
    toggle.setAttribute('aria-expanded',String(open))
    list.hidden = !open
    redraw()
  }
  toggle.onclick = () => menu(!!list.hidden)
  document.addEventListener('pointerdown', event => {
    if (!list.hidden && !el('layers').contains(event.target as Node)) menu(false)
  })
  document.addEventListener('keydown', event => {
    if (!list.hidden && event.key === 'Escape') {
      menu(false)
      toggle.focus()
    }
  })
  const {satellite, perimeter, dnbr} = surface.uniforms
  for (const [id, uniform] of Object.entries({imagery:satellite, boundary:perimeter, dnbr})) {
    const button = el(id) as HTMLButtonElement
    button.onclick = async () => {
      if (id === 'dnbr' && !uniform.value) {
        el('layer-error').hidden = true
        button.disabled = true
        button.setAttribute('aria-busy','true')
        try {
          await surface.prepare('dnbr')
        } catch {
          el('layer-error').hidden = false
          return
        } finally {
          button.disabled = false
          button.removeAttribute('aria-busy')
        }
      }
      uniform.value = !uniform.value
      button.setAttribute('aria-checked',String(uniform.value))
      el('legend').hidden = !dnbr.value
      attribution(perimeter.value, satellite.value, dnbr.value)
      redraw()
    }
  }
}

async function start() {
  const data = await readScene()
  const renderer = new WebGLRenderer({canvas,antialias:true})
  renderer.setClearColor(0xebecef)
  const scene = new Scene()
  const surface = await loadTerrain(base, data, 'model')
  const {mesh, floor, walls, half, corners} = relief(data,surface)
  scene.add(mesh,walls,floor)
  const {heightAt} = surface
  const {span,focus} = data.grid
  const compact = matchMedia('(max-width: 760px), (max-height: 610px)')
  const camera = new PerspectiveCamera(26,1,10,span*6)
  const orbit = new OrbitControls(camera,canvas)
  orbit.minPolarAngle = .0001
  orbit.maxPolarAngle = rad(73)
  orbit.minDistance = focus*.068
  orbit.screenSpacePanning = false
  orbit.rotateSpeed = .52
  orbit.zoomSpeed = 1.12

  const labels = data.places.filter(p => Math.abs(p.x)<half.x && Math.abs(p.z)<half.y).map(place => {
    const tag = document.createElement('span')
    tag.textContent = place.name
    el('places').append(tag)
    return { point:new Vector3(place.x,place.y,place.z), tag }
  })
  const obstacles = document.querySelectorAll<HTMLElement>('.brand, #layers, #layer-list, .summary, .navigation, #scale, #sources')
  function visible(point: Vector3) {
    if (camera.position.y > data.elevation.max*3) return true
    const ray = camera.position.clone().sub(point)
    const steps = Math.ceil(ray.length()/(span/512))
    for (let i=1; i<steps; i++) {
      const t = i/steps, x = point.x+t*ray.x, z = point.z+t*ray.z
      if (Math.abs(x)>half.x || Math.abs(z)>half.y) break
      if (point.y+t*ray.y+35 < heightAt(x,z)) return false
    }
    return true
  }
  function drawLabels() {
    const {clientWidth:w,clientHeight:h} = canvas
    const taken = Array.from(obstacles, node => node.getBoundingClientRect())
    const widths = labels.map(({tag}) => tag.offsetWidth)
    for (const [i,{point,tag}] of labels.entries()) {
      tag.style.visibility = 'hidden'
      const p = point.clone().project(camera)
      if (Math.abs(p.z)>=1 || Math.abs(p.x)>1 || Math.abs(p.y)>1 || !visible(point)) continue
      const x = Math.round((p.x+1)*w/2), y = Math.round((1-p.y)*h/2)
      // When north is up, coastal labels fit over the water to the west.
      const preferLeft = w > 760 || x > w/2 || Math.abs(orbit.getAzimuthalAngle()) < .001
      for (const left of [preferLeft,!preferLeft]) {
        const box = new DOMRect(x-(left ? widths[i]+8 : 4),y-8,widths[i]+12,16)
        if (box.left<8 || box.right>w-8 || box.top<10 || box.bottom>h-10) continue
        if (taken.some(b => box.left<b.right+5 && box.right>b.left-5 &&
            box.top<b.bottom+5 && box.bottom>b.top-5)) continue
        tag.classList.toggle('left',left)
        tag.style.transform = `translate(${left ? x-widths[i] : x}px,${y}px)`
        tag.style.visibility = 'visible'
        taken.push(box)
        break
      }
    }
  }

  let pending = false
  function redraw() {
    if (pending) return
    pending = true
    requestAnimationFrame(() => {
      pending = false
      renderer.render(scene,camera)
      const mpp = 2*orbit.getDistance()*Math.tan(rad(camera.fov/2))/canvas.clientHeight
      const ideal = Math.min(98,canvas.clientWidth*.14)*mpp
      const step = 10**Math.floor(Math.log10(ideal))
      const units = step * (ideal/step>=5 ? 5 : ideal/step>=2 ? 2 : 1)
      el('scale').style.setProperty('--bar-width',units/mpp+'px')
      el('scale').textContent = units >= 1000 ? units/1000+' km' : units+' m'
      el('dial').style.setProperty('--bearing',orbit.getAzimuthalAngle()+'rad')
      const flat = orbit.getPolarAngle()<.01
      const tilt = el('tilt')
      tilt.textContent = flat ? '3D' : '2D'
      tilt.title = flat ? t.tilt : t.above
      tilt.setAttribute('aria-label',tilt.title)
      drawLabels()
    })
  }
  let fitted: 'oblique' | 'overhead' | null = 'oblique'
  orbit.addEventListener('change', () => {
    fitted = null
    const {target} = orbit
    // Keep the focus on the terrain, even after a large two-finger pan.
    const delta = target.clone().negate()
    target.x = MathUtils.clamp(target.x,-half.x*.96,half.x*.96)
    target.z = MathUtils.clamp(target.z,-half.y*.96,half.y*.96)
    target.y = heightAt(target.x,target.z)
    const eye = camera.position.add(delta.add(target))
    if (Math.abs(eye.x)<half.x && Math.abs(eye.z)<half.y) {
      eye.y = Math.max(eye.y,heightAt(eye.x,eye.z)+115)
    }
    camera.lookAt(target)
    main.classList.add('exploring')
    redraw()
  })
  function home(flat = false) {
    const portrait = camera.aspect < .85
    const bearing = flat || portrait || compact.matches ? 0 : rad(-31)
    const tilt = flat ? .0001 : rad(portrait ? 34 : camera.aspect>1.95 ? 58 : 51)
    const eye = new Vector3().setFromSphericalCoords(1,tilt,bearing)
    const right = new Vector3(Math.cos(bearing),0,-Math.sin(bearing))
    const up = eye.clone().cross(right)
    const tan = Math.tan(rad(camera.fov/2))
    const forward = new Vector3(Math.sin(bearing),0,Math.cos(bearing))
    orbit.target.set(0,heightAt(0,0),0)
    // Fit the near and far edges in perspective, then centre their projection.
    let distance = 0
    // At zero bearing the south edge spans the caption on a short screen.
    const reserveCaption = compact.matches && !portrait && !document.fullscreenElement
    const horizontal = portrait ? .92 : reserveCaption ? .78 : .86
    let vertical = portrait ? .63 : flat ? .76 : .868
    let offsetY = portrait ? .13 : flat ? .065 : .019
    // Keep the initial terrain between the logo and the date/pager on short phones.
    if (portrait && compact.matches && !document.fullscreenElement && canvas.clientHeight < 660) {
      const top = main.querySelector('.brand')!.getBoundingClientRect().bottom + 4
      const bottom = main.querySelector('.summary')!.getBoundingClientRect().top - 4
      const { clientWidth: w, clientHeight: h } = canvas
      vertical = MathUtils.clamp((bottom - top) / h, .25, vertical)
      offsetY = 0
      camera.setViewOffset(w, h, 0, (h - top - bottom) / 2, w, h)
    }
    if (reserveCaption) {
      // Narrow landscape screens also need clearance below the logo and menu.
      vertical = camera.aspect < 2.2 ? .56 : .67
      offsetY = camera.aspect < 2.2 ? .045 : .155
    }
    for (let i=0; i<4; i++) {
      const projected = corners.map(xyz => {
        const p = new Vector3(...xyz).sub(orbit.target)
        return {x:p.dot(right),y:p.dot(up),z:p.dot(eye)}
      })
      distance = Math.max(...projected.map(p => p.z + Math.max(
        Math.abs(p.x)/camera.aspect/horizontal,Math.abs(p.y)/(vertical+Math.sign(p.y)*offsetY),
      )/tan))
      if (i===3) break
      const mid = (a: number[]) => (Math.min(...a)+Math.max(...a))/2
      const dx = mid(projected.map(p => p.x/(distance-p.z)))
      const dy = mid(projected.map(p => p.y/(distance-p.z))) - offsetY*tan
      orbit.target.addScaledVector(right,dx*distance)
      orbit.target.addScaledVector(forward,-dy*distance/Math.cos(tilt))
      orbit.target.y = heightAt(orbit.target.x,orbit.target.z)
    }
    orbit.maxDistance = distance*1.35
    camera.position.copy(eye).multiplyScalar(distance).add(orbit.target)
    orbit.update()
    main.classList.toggle('exploring',flat)
    fitted = flat ? 'overhead' : 'oblique'
    redraw()
  }
  function resize() {
    const {clientWidth:w,clientHeight:h} = canvas
    if (!w || !h) return
    camera.aspect = w/h
    camera.fov = Math.min(36,44/camera.aspect)
    if (camera.view?.enabled) camera.clearViewOffset()
    camera.updateProjectionMatrix()
    renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1,2,Math.sqrt(4_000_000/(w*h))))
    renderer.setSize(w,h,false)
    if (fitted) home(fitted === 'overhead')
    else redraw()
  }
  const zoomIn = () => orbit.dollyIn(.78)
  const zoomOut = () => orbit.dollyOut(.78)
  el('home').onclick = () => home()
  el('north').onclick = () => orbit.rotateLeft(orbit.getAzimuthalAngle())
  el('tilt').onclick = () => {
    if (fitted) home(fitted === 'oblique')
    else orbit.rotateUp(orbit.getPolarAngle()<.01 ? -rad(51) : orbit.getPolarAngle())
  }
  el('in').onclick = zoomIn
  el('out').onclick = zoomOut
  canvas.addEventListener('keydown', e => {
    if (e.altKey || e.ctrlKey || e.metaKey) return
    const dx = Number(e.key==='ArrowRight') - Number(e.key==='ArrowLeft')
    const dy = Number(e.key==='ArrowUp') - Number(e.key==='ArrowDown')
    if (dx || dy) {
      if (e.shiftKey) orbit.pan(-dx*45,-dy*45)
      else if (dx) orbit.rotateLeft(rad(dx*7))
      else orbit.rotateUp(rad(dy*5))
    } else if (e.key==='+' || e.key==='=') zoomIn()
    else if (e.key==='-') zoomOut()
    else if (e.key==='Home') home()
    else return
    e.preventDefault()
  })
  controls(surface,redraw)
  resize()
  new ResizeObserver(resize).observe(canvas)
  const panels = new ResizeObserver(redraw)
  obstacles.forEach(e => panels.observe(e))
  document.fonts.ready.then(redraw)
  canvas.addEventListener('webglcontextrestored',redraw)
  await new Promise<void>(resolve => requestAnimationFrame(() => resolve()))
  el('status').hidden = true
}
start().catch(unavailable).finally(() => main.setAttribute('aria-busy','false'))
