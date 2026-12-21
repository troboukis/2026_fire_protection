import {
  createIcons, ArrowUpRight, Check, ChevronDown, CircleQuestionMark, Database, Hand, Layers,
  Maximize, Minimize, Mouse, Plus, Minus, Rotate3d, RotateCcw, X,
} from 'lucide'
import { type Case } from './terrain'
import { viewer, type Layers as LayerState } from './viewer'

import { attribution, base, el, main, readScene, t, unavailable } from './interface'

createIcons({ icons: {
  ArrowUpRight, Check, ChevronDown, CircleQuestionMark, Database, Hand, Layers,
  Maximize, Minimize, Mouse, Plus, Minus, Rotate3d, RotateCcw, X,
} })

function caption(data: Case, {imagery, boundary, dnbr, antinero}: LayerState) {
  const source = data.burn.source.split(' · ')[0]
  const description = dnbr
    ? [t.captionSeverity, boundary && t.captionOutline]
    : [boundary && t.captionBurn, imagery ? t.captionImage : t.captionShade]
  el('description').textContent = description.filter(Boolean).join(' ').replace('{{source}}', source)
  attribution(boundary, imagery, dnbr, antinero)
}

function disclose(id: string, open: boolean) {
  const button = el(id)
  el(button.getAttribute('aria-controls')!).hidden = !open
  button.setAttribute('aria-expanded', String(open))
  if (id === 'summary-toggle') {
    button.title = open ? t.collapse : t.expand
    button.setAttribute('aria-label', button.title)
  }
  fitLayerMenu()
}
// Constrain the scrollable legend to the free space above the map controls.
const panel = el('layer-list')
const map = document.querySelector('.map')!
const obstacles = document.querySelectorAll('.summary, .navigation, #scale')
function fitLayerMenu() {
  if (panel.hidden) return
  const {left, top, right} = panel.getBoundingClientRect()
  let bottom = map.getBoundingClientRect().bottom
  for (const obstacle of obstacles) {
    const box = obstacle.getBoundingClientRect()
    if (box.left < right && box.right > left) bottom = Math.min(bottom, box.top)
  }
  panel.style.maxHeight = Math.max(100, bottom-top-10) + 'px'
}
const panelObserver = new ResizeObserver(fitLayerMenu)
panelObserver.observe(map)
obstacles.forEach(node => panelObserver.observe(node))
const compact = matchMedia('(max-width: 760px), (max-height: 610px)')
function sizePanels() {
  disclose('layer-toggle', !compact.matches)
  disclose('summary-toggle', !compact.matches)
}
sizePanels()
compact.addEventListener('change', sizePanels)
for (const id of ['layer-toggle', 'summary-toggle']) {
  el(id).onclick = () => disclose(id, el(id).getAttribute('aria-expanded') !== 'true')
}

async function start() {
  try {
    const data = await readScene()
    caption(data, {imagery:true, boundary:true, dnbr:false, antinero:false})
    await viewer(base, data, layers => caption(data, layers))
    el('status').hidden = true
  } catch (error) {
    unavailable(error)
  } finally {
    main.setAttribute('aria-busy', 'false')
  }
}
void start()
