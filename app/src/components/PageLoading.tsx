import { useAppI18n } from '../i18n/useAppI18n'
import { Skeleton, SkeletonContent, type SkeletonVariant } from './Skeleton'

export default function PageLoading({ variant = 'article', columns }: { variant?: SkeletonVariant; columns?: number }) {
  const { t } = useAppI18n()
  return (
    <main className="page-loading" role="status" aria-live="polite">
      <span className="sr-only">{t('common:loadingPage')}</span>
      <div className="skeleton-page-heading" aria-hidden="true">
        <Skeleton width="8rem" height="0.7rem" />
        <Skeleton width="min(75%, 32rem)" height="2.5rem" />
        <Skeleton width="min(90%, 42rem)" />
      </div>
      <div className="page-loading__content">
        <SkeletonContent variant={variant} columns={columns} />
      </div>
    </main>
  )
}
