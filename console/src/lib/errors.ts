import { ApiError } from './api'

const HINTS: Record<string, string> = {
  NetworkError: 'Check that the server is running and reachable from this browser.',
  AccessDenied: 'These keys are not allowed to do this. Sign in with keys whose policies allow it.',
  SignatureDoesNotMatch: 'The secret key or the region is wrong. Check both.',
  InvalidAccessKeyId: 'This server has no such access key. Check it.',
  ExpiredToken: 'Your single sign-on session has ended. Sign in again.',
  RequestTimeTooSkewed: "This computer's clock is more than 15 minutes off the server's. Set it right and try again.",
  QuotaExceeded: 'The bucket is at its quota. Raise the quota or delete objects.',
  BucketAlreadyOwnedByYou: 'Open it from the Buckets page, or choose another name.',
  BucketAlreadyExists: 'Choose another name.',
  InvalidBucketName: 'Use 3 to 63 lowercase letters, digits, dots and hyphens, not shaped like an IP address.',
  BucketNotEmpty: 'Delete every object in the bucket first, including earlier versions and delete markers in a versioned bucket.',
}

// Where S3's own wording misleads someone using the console.
const TITLES: Record<string, string> = {
  BucketAlreadyOwnedByYou: 'You already have a bucket with this name',
  BucketAlreadyExists: 'That bucket name is taken',
  InvalidBucketName: 'That bucket name is not allowed',
}

export function explain(e: unknown): { title: string; detail?: string } {
  // The console's own messages are plain Errors; what the browser throws is a subclass.
  if (e instanceof Error && e.constructor === Error) return { title: e.message }
  if (!(e instanceof ApiError)) return { title: 'Something broke in the console', detail: String((e as Error)?.message ?? e) }
  return { title: TITLES[e.code] ?? e.message, detail: HINTS[e.code] ?? `Error ${e.status ? e.status + ' ' : ''}${e.code}.` }
}

export const isDenied = (e: unknown) => e instanceof ApiError && e.code === 'AccessDenied'
