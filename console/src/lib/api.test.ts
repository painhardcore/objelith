import { expect, test } from 'bun:test'
import { Client, prettyXml, type Version } from './api'

test('pretty XML adds no text to elements', () => {
  const x = '<Rule><ID>a b</ID><Filter><Prefix></Prefix></Filter></Rule>'
  expect(prettyXml(x)).toBe('<Rule>\n<ID>a b</ID>\n<Filter>\n<Prefix></Prefix></Filter></Rule>')
})

test("a page of a key's versions leads to the next only while that key has more", async () => {
  const client = new Client({ accessKey: 'a', secretKey: 's', region: 'r' })
  const page = (key: string) => ({ folders: [], versions: ['k', 'k', 'k2'].map((k, i) => ({ key: k, id: String(i) }) as Version), next: { key, id: '1' } })
  client.versions = async () => page('k')
  expect(await client.versionsOf('b', 'k', null)).toMatchObject({ versions: [{ id: '0' }, { id: '1' }], next: { key: 'k' } })
  client.versions = async () => page('k2')
  expect((await client.versionsOf('b', 'k', null)).next).toBeNull()
})
