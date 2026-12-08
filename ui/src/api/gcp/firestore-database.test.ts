import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import {
  DEFAULT_DATABASE,
  getDocument,
  listCollections,
  listDatabases,
  listDocuments,
  updateDocument,
} from './firestore'

/**
 * The selected Firestore database travels as ?database=; the implicit (default)
 * database is omitted so every existing default-database URL stays unchanged.
 */
describe('Firestore database query parameter', () => {
  let calls: string[]

  beforeEach(() => {
    vi.stubGlobal('window', { location: { origin: 'http://localhost:4567' } })
    calls = []
    vi.stubGlobal(
      'fetch',
      vi.fn((input: RequestInfo | URL) => {
        calls.push(String(input))
        return Promise.resolve(
          new Response(JSON.stringify({}), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          }),
        )
      }),
    )
  })

  afterEach(() => {
    vi.unstubAllGlobals()
    vi.restoreAllMocks()
  })

  const databaseOf = (url: string) => new URL(url).searchParams.get('database')
  const lastCall = () => calls[calls.length - 1]!

  it('sends the selected database on list requests', async () => {
    await listCollections({ database: 'orders-db' })
    expect(databaseOf(lastCall())).toBe('orders-db')

    await listDocuments('users', { database: 'orders-db' })
    expect(databaseOf(lastCall())).toBe('orders-db')
  })

  it('omits the default database from list requests', async () => {
    await listCollections({ database: DEFAULT_DATABASE })
    expect(new URL(lastCall()).searchParams.has('database')).toBe(false)

    await listCollections()
    expect(new URL(lastCall()).searchParams.has('database')).toBe(false)
  })

  it('sends the selected database on read and write requests', async () => {
    await getDocument('users', 'alice', { database: 'orders-db' })
    expect(databaseOf(lastCall())).toBe('orders-db')

    await updateDocument('users', 'alice', { fields: {} }, { database: 'orders-db' })
    expect(databaseOf(lastCall())).toBe('orders-db')
  })

  it('lists databases for the picker', async () => {
    await listDatabases()
    expect(new URL(lastCall()).pathname).toBe('/api/ui/v1/gcp/firestore/databases')
  })
})
