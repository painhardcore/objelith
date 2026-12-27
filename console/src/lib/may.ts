import { useQuery } from '@tanstack/react-query'
import { useSession } from './session'

/** The writes the server answers for, in `may` of src/s3.rs. */
export type BucketAction = `s3:${'CreateBucket' | 'PutObject' | 'DeleteObject' | 'DeleteObjectVersion' | 'PutObjectTagging' | 'PutObjectRetention' | 'PutObjectLegalHold' | 'DeleteBucket' | 'PutBucketVersioning' | 'PutBucketObjectLockConfiguration' | 'PutEncryptionConfiguration' | 'PutBucketTagging' | 'PutBucketWebsite' | 'DeleteBucketWebsite' | 'PutBucketLogging' | 'PutBucketCORS' | 'PutBucketPublicAccessBlock' | 'PutBucketPolicy' | 'DeleteBucketPolicy' | 'PutLifecycleConfiguration' | 'PutInventoryConfiguration' | 'PutBucketNotification' | 'PutReplicationConfiguration'}`

export type May = (action: BucketAction) => boolean

/** Whether these keys may do an action under `prefix` of `bucket`, or without a bucket create one,
 * to hide what would be refused.
 * The server decides again on each request, so anything unknown is allowed here. */
export function useMay(bucket?: string, prefix = ''): May {
  const { client, root } = useSession()
  const q = useQuery({
    queryKey: ['may', client.credentials.accessKey, bucket, prefix],
    queryFn: () => client.admin<Record<string, boolean>>('POST', 'me/allowed', { bucket, prefix }),
    enabled: !root,
    retry: false,
    staleTime: 60_000,
  })
  return (action) => root || q.data?.[action] !== false
}
