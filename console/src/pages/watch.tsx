import { Page, PageHeader } from '@/components/page'
import Activity from '@/pages/bucket-activity'

export default function Watch() {
  return (
    <Page>
      <PageHeader title="Watch" lead="Every object change on the cluster as it is stored: uploads, copies, deletes and lifecycle expiries. Nothing is kept: leave the page and the list starts over." />
      <Activity />
    </Page>
  )
}
