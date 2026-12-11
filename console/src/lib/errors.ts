import { ApiError } from './api'

const HINTS: Record<string, string> = {
  NetworkError: 'Check that the server is running and reachable from this browser.',
  AccessDenied: 'These keys are not allowed to do this. Sign in with keys whose policies allow it.',
  SignatureDoesNotMatch: 'The secret key or the region is wrong. Check both.',
  InvalidAccessKeyId: 'This server has no such access key. Check it.',
  ExpiredToken: 'Your single sign-on session has ended. Sign in again.',
  RequestTimeTooSkewed: "This computer's clock is more than 15 minutes off the server's. Set it right and try again.",
  QuotaExceeded: 'The bucket is at its quota. Raise the quota or delete objects.',
  BucketNotEmpty: 'Delete every object in the bucket first, including earlier versions and delete markers in a versioned bucket.',
}

export function explain(e: unknown) {
  if (!(e instanceof ApiError)) return { title: 'Something broke in the console', detail: String((e as Error)?.message ?? e) }
  return { title: e.message, detail: HINTS[e.code] ?? `The server answered ${e.status ? e.status + ' ' : ''}${e.code}.` }
}

export const isDenied = (e: unknown) => e instanceof ApiError && e.code === 'AccessDenied'
