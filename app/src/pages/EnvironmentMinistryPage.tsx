import PageSections, { PageSection } from '../components/PageSections'
import { useOverviewUi } from '../i18n/overview'
import EnvironmentMinistryDashboard from '../components/EnvironmentMinistryDashboard'
import ErrorBoundary from '../components/ErrorBoundary'

export default function EnvironmentMinistryPage() {
  const ui = useOverviewUi()
  return (
    <main>
      <PageSections page="/environment-ministry">
        <PageSection id="dashboard"><ErrorBoundary fallback={<div className="environment-dashboard__error">{ui("Η ενότητα του Υπουργείου Περιβάλλοντος δεν είναι διαθέσιμη προσωρινά.")}</div>}>
        <EnvironmentMinistryDashboard />
      </ErrorBoundary></PageSection>
      </PageSections>
    </main>
  )
}
