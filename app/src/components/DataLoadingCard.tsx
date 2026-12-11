import { useAppI18n } from '../i18n/useAppI18n'
import { SkeletonContent, type SkeletonVariant } from './Skeleton'

type Props = {
  title?: string
  message?: string
  className?: string
  compact?: boolean
  variant?: SkeletonVariant
  columns?: number
}

export default function DataLoadingCard({
  title,
  message,
  className,
  compact = false,
  variant = compact ? 'text' : 'cards',
  columns,
}: Props) {
  const { t } = useAppI18n()
  return (
    <div
      className={`data-loading-card data-loading-card--${variant}${compact ? ' data-loading-card--compact' : ''}${className ? ` ${className}` : ''}`}
      role="status"
      aria-live="polite"
    >
      <span className="sr-only">{title ?? t('common:loadingData')}. {message ?? t('common:retrievingLatest')}</span>
      <SkeletonContent variant={variant} columns={columns} />
    </div>
  )
}
