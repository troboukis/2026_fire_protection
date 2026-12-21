import { getPageMetadata, metadataElements } from './pageMetadata'
import { isManagedMetadataTag } from './metadataHtml'

let activeDocument: Document | undefined
let activeCanonical: string | undefined

export function syncDocumentMetadata(pathname: string, published = true): void {
  if (typeof document === 'undefined' || !document.head) return
  const metadata = getPageMetadata(pathname)
  if (!metadata) return
  if (published && activeDocument === document && activeCanonical === metadata.canonical && document.title === metadata.title) return
  document.documentElement.lang = metadata.language
  document.title = published ? metadata.title : '404 | FireWatch'
  for (const element of document.head.querySelectorAll('meta, link')) {
    if (isManagedMetadataTag(element.outerHTML) || element.hasAttribute('data-unpublished')) element.remove()
  }
  if (!published) {
    const robots = document.createElement('meta')
    robots.name = 'robots'
    robots.content = 'noindex'
    robots.dataset.unpublished = ''
    document.head.appendChild(robots)
    activeCanonical = undefined
    return
  }
  for (const { tag, attributes } of metadataElements(metadata)) {
    const element = document.createElement(tag)
    for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, value)
    document.head.appendChild(element)
  }
  activeDocument = document
  activeCanonical = metadata.canonical
}
