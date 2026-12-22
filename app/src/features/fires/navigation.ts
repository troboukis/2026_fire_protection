import { sortFires, type Fire, type FireSort } from './catalogue'

export function readFireSort(search: string): FireSort {
  const sort = new URLSearchParams(search).get('sort')
  return {
    field: sort === 'area-asc' || sort === 'area-desc' ? 'area' : 'date',
    ascending: sort === 'area-asc' || sort === 'date-asc',
  }
}

export function fireSortSearch(sort: FireSort, search = '') {
  // Preserve the spelling of unrelated parameters, including repeated keys.
  const params = search.slice(1).split('&').filter(pair => pair && !new URLSearchParams(pair).has('sort'))
  if (sort.field !== 'date' || sort.ascending) {
    params.push('sort=' + sort.field + (sort.ascending ? '-asc' : '-desc'))
  }
  return params.length ? '?' + params.join('&') : ''
}

export function fireNeighbours(rows: readonly Fire[], sort: FireSort, current: number, published: Set<number>) {
  const ids = sortFires(rows, sort).map(row => row.copernicus_id).filter(id => published.has(id))
  const index = ids.indexOf(current)
  return { previous: ids[index - 1], next: index < 0 ? undefined : ids[index + 1] }
}
