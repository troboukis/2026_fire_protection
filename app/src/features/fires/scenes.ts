import el from '../../i18n/catalogs/firePlaces.el.json'
import en from '../../i18n/catalogs/firePlaces.en.json'
import terrain from './terrain.generated.json'
import westAttica from './westAttica.generated.json'

// Only the small index is shared. Each document references one immutable terrain set.
export const westAtticaId = 601665
const pilot = {
  id: westAtticaId, path: '/fires/west-attica-2026', version: westAttica.version, title: null,
  image: '/social/west-attica-model.webp', thumbnail: '/social/west-attica-thumbnail.webp',
}

export const regionalScenes = Object.entries(terrain).map(([id, entry]) => {
  const titleKey = entry.place.replace(/^place/, 'title') as keyof typeof el
  const prefix = `/social/fire-${id}-${entry.version}`
  return {
    id: Number(id), path: '/fires/' + id, version: entry.version, year: entry.year,
    title: { el: el[titleKey], en: en[titleKey] },
    image: prefix + '.webp', thumbnail: prefix + '-thumbnail.webp',
  }
})

export const scenes = [pilot, ...regionalScenes]
export const sceneById = new Map(scenes.map(scene => [scene.id, scene]))
