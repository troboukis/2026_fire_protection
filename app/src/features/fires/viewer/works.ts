import { CanvasTexture, Vector3 } from 'three'

export type Works = {
  categories: { label: string, color: string, kind: 'area' | 'point' | 'line', count: number }[]
  featureCount: number
  center: [number, number]
  span: number
}

// The pipeline has already projected every path into local decimetres.
// Rasterize at the current scale, then let the terrain shader drape the
// result. No elevation sampling, floating lines or separate depth buffer.
export function workTextures(data: Works, bytes: ArrayBuffer) {
  const paths = JSON.parse(new TextDecoder().decode(bytes))
  const groups = data.categories.map((category, i) => {
    const features = paths[i]
    if (features.length !== category.count) throw new Error('Antinero feature count mismatch')
    const points = category.kind === 'point' ? features as [number, number][] : []
    const shapes = category.kind === 'point' ? [] : (features as string[]).map(d => new Path2D(d))
    return {...category, shapes, points, enabled: true}
  })
  // Roads first, then the actual extents of the firebreaks, then point symbols.
  const order = ['line', 'area', 'point']
  const layers = [...groups].sort((a,b) => order.indexOf(a.kind) - order.indexOf(b.kind))

  function surface(size: number) {
    const canvas = document.createElement('canvas')
    canvas.width = canvas.height = size
    const ctx = canvas.getContext('2d')!
    const texture = new CanvasTexture(canvas)
    texture.flipY = false
    texture.premultiplyAlpha = true
    texture.anisotropy = 4
    const frame = new Vector3()
    let lastScale = 0

    function paint(x: number, z: number, span: number, scale: number) {
      // Reuse a texture across rotation, small pans, and small changes of zoom.
      if (frame.z === span && lastScale === scale &&
          Math.max(Math.abs(x-frame.x), Math.abs(z-frame.y)) < span*.14) return
      lastScale = scale
      frame.set(x, z, span)
      ctx.resetTransform()
      ctx.clearRect(0, 0, size, size)
      const ppm = size/span
      ctx.setTransform(ppm/10, 0, 0, ppm/10, size/2-x*ppm, size/2-z*ppm)
      ctx.lineCap = ctx.lineJoin = 'round'
      const unit = 10 * Math.max(scale, .72 / ppm)
      for (const {enabled, shapes, points, kind, color} of layers) {
        if (!enabled) continue
        ctx.strokeStyle = '#0b1119cc'
        ctx.lineWidth = unit * (kind === 'line' ? 3.25 : 3.4)
        for (const shape of shapes) ctx.stroke(shape)
        ctx.strokeStyle = ctx.fillStyle = color
        ctx.lineWidth = unit * (kind === 'line' ? 1.95 : 1.75)
        for (const shape of shapes) {
          if (kind === 'area') ctx.fill(shape, 'evenodd')
          ctx.stroke(shape)
        }
        ctx.strokeStyle = '#101215'
        ctx.lineWidth = 1.35 * unit
        for (const [px, py] of points) {
          ctx.beginPath()
          ctx.arc(px, py, 4.1*unit, 0, 2*Math.PI)
          ctx.fill()
          ctx.stroke()
        }
      }
      texture.needsUpdate = true
    }
    return {texture, frame, paint}
  }

  const region = surface(2048)
  const detail = surface(1536)
  function update(target: Vector3, mpp: number, width: number, height: number) {
    // Keep an overview on distant hills even when the centre is highly magnified.
    const scale = 2 ** (Math.round(2*Math.log2(mpp))/2)
    region.paint(...data.center, data.span, Math.max(scale, data.span/2048*.72))
    const span = scale*Math.max(1536, width*1.6, height*2)
    if (span < data.span*.8) detail.paint(target.x, target.z, span, scale)
    else detail.frame.z = 0
  }
  function filter(index: number, enabled: boolean) {
    groups[index].enabled = enabled
    region.frame.z = detail.frame.z = 0
  }
  return {region, detail, update, filter}
}
