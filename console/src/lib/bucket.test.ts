import { expect, test } from 'bun:test'
import { lockXml, reaches } from './bucket'

test('a policy reaches the buckets its Allow statements name', () => {
  const allow = (Resource: string | string[], Effect = 'Allow') => ({ Version: '2012-10-17', Statement: [{ Effect, Action: 's3:*', Resource }] })
  for (const r of ['*', 'arn:aws:s3:::*', 'arn:aws:s3:::logs', 'arn:aws:s3:::logs/a/*', 'arn:aws:s3:::lo*/x', 'arn:aws:s3:::log?']) expect(reaches(allow(r), 'logs')).toBe(true)
  for (const r of ['arn:aws:s3:::logs2', 'arn:aws:s3:::log', 'arn:aws:s3:::l.gs']) expect(reaches(allow(r), 'logs')).toBe(false)
  expect(reaches(allow('arn:aws:s3:::logs', 'Deny'), 'logs')).toBe(false)
})

test('a retention in years stays in years', () => {
  expect(lockXml({ enabled: true, mode: 'GOVERNANCE', days: null, years: 2 })).toContain('<Years>2</Years>')
})
