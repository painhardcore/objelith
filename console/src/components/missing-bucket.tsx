import { Page, PageHeader } from '@/components/page'
import { Problem } from '@/components/problem'

/** A bucket that is not there, in place of pages that would act on it. */
export function MissingBucket({ bucket, error }: { bucket: string; error: unknown }) {
  return (
    <Page>
      <PageHeader title={bucket} />
      <Problem error={error} />
    </Page>
  )
}
