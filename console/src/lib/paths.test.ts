import { expect, test } from 'bun:test'
import { bucketHref, folders, parseBucketPath } from './paths'

test('breadcrumbs lead to folders with empty names too', () => {
  expect(folders('')).toEqual([])
  expect(folders('/')).toEqual([{ label: '/', prefix: '/' }])
  expect(folders('a//b/')).toEqual([
    { label: 'a', prefix: 'a/' },
    { label: '/', prefix: 'a//' },
    { label: 'b', prefix: 'a//b/' },
  ])
  expect(parseBucketPath(bucketHref('bkt', 'a//b/'))).toEqual({ bucket: 'bkt', prefix: 'a//b/' })
})
