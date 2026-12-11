import type { CSSProperties } from 'react'

type SkeletonProps = {
  width?: CSSProperties['width']
  height?: CSSProperties['height']
  className?: string
}

export function Skeleton({ width, height, className = '' }: SkeletonProps) {
  return <span aria-hidden="true" className={`skeleton ${className}`} style={{ width, height }} />
}

export type SkeletonVariant = 'text' | 'cards' | 'news' | 'table' | 'map' | 'chart' | 'dashboard' | 'article'

function Lines() {
  return (
    <div className="skeleton-lines">
      <Skeleton width="32%" height="0.65rem" />
      <Skeleton width="88%" />
      <Skeleton width="72%" />
      <Skeleton width="52%" height="0.65rem" />
    </div>
  )
}

export function SkeletonContent({ variant, columns = 8 }: { variant: SkeletonVariant; columns?: number }) {
  if (variant === 'table') {
    const columnNames = columns === 6
      ? ['date', 'org', 'title', 'procedure', 'amount', 'ref']
      : ['date', 'org', 'title', 'cpv', 'beneficiary', 'procedure', 'amount', 'ref']
    return (
      <table className={`contracts-table skeleton-table${columns === 6 ? ' diavgeia-table' : ''}`} aria-hidden="true">
        <colgroup>{columnNames.map(name => <col key={name} className={`contracts-col contracts-col--${name}`} />)}</colgroup>
        <thead><tr>{columnNames.map(name => <th key={name}><Skeleton width="70%" /></th>)}</tr></thead>
        <tbody>
          {Array.from({ length: 8 }, (_, row) => (
            <tr key={row}>{columnNames.map((name, column) => (
              <td key={name}>
                <Skeleton width={column === 2 ? '94%' : '76%'} />
                {(column === 1 || column === 2) && <Skeleton width="58%" />}
              </td>
            ))}</tr>
          ))}
        </tbody>
      </table>
    )
  }
  if (variant === 'map') {
    return (
      <div className="skeleton-map" aria-hidden="true">
        <Skeleton className="skeleton-map__canvas" />
        <div className="skeleton-map__controls"><Skeleton /><Skeleton /></div>
        <Skeleton className="skeleton-map__legend" />
      </div>
    )
  }
  if (variant === 'chart') {
    return (
      <div className="skeleton-chart" aria-hidden="true">
        <Skeleton className="skeleton-chart__plot" />
        <div className="skeleton-chart__ticks"><Skeleton /><Skeleton /><Skeleton /><Skeleton /></div>
      </div>
    )
  }
  if (variant === 'dashboard') {
    return (
      <div className="skeleton-dashboard" aria-hidden="true">
        <div className="skeleton-dashboard__summary">
          <Skeleton width="38%" height="0.7rem" />
          <Skeleton width="72%" height="3.5rem" />
          <Lines />
        </div>
        <SkeletonContent variant="map" />
        <div className="skeleton-dashboard__metrics">
          {Array.from({ length: 4 }, (_, i) => <Lines key={i} />)}
        </div>
      </div>
    )
  }
  if (variant === 'article') {
    return (
      <div className="skeleton-article" aria-hidden="true">
        <Skeleton width="92%" /><Skeleton width="98%" /><Skeleton width="82%" />
        <Skeleton height="16rem" />
        <Skeleton width="96%" /><Skeleton width="86%" />
      </div>
    )
  }
  if (variant === 'cards' || variant === 'news') {
    return (
      <div className={`skeleton-cards${variant === 'news' ? ' skeleton-cards--news' : ''}`} aria-hidden="true">
        {Array.from({ length: 3 }, (_, i) => (
          <div className="skeleton-cards__item" key={i}>
            {variant === 'news' && <Skeleton height="8rem" />}
            <Lines />
            {variant === 'cards' && <Skeleton width="55%" height="2rem" />}
          </div>
        ))}
      </div>
    )
  }
  return <div aria-hidden="true"><Lines /></div>
}
