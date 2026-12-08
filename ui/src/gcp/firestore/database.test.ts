import { describe, expect, it } from 'vitest'
import { DEFAULT_DATABASE } from '../../api/gcp/firestore'
import { databaseFromParams, withDatabase } from './database'

describe('databaseFromParams', () => {
  it('defaults to the implicit database when the param is absent', () => {
    expect(databaseFromParams(new URLSearchParams(''))).toBe(DEFAULT_DATABASE)
  })

  it('reads a named database', () => {
    expect(databaseFromParams(new URLSearchParams('database=orders-db'))).toBe('orders-db')
  })

  it('treats an explicit (default) as the default database', () => {
    expect(databaseFromParams(new URLSearchParams('database=%28default%29'))).toBe(DEFAULT_DATABASE)
  })
})

describe('withDatabase', () => {
  it('leaves the path unchanged for the default database', () => {
    expect(withDatabase('/gcp/firestore/collections', DEFAULT_DATABASE)).toBe(
      '/gcp/firestore/collections',
    )
    expect(withDatabase('/gcp/firestore/collections?collection=users', '(default)')).toBe(
      '/gcp/firestore/collections?collection=users',
    )
  })

  it('appends the database to a path without a query string', () => {
    expect(withDatabase('/gcp/firestore/collections/users', 'orders-db')).toBe(
      '/gcp/firestore/collections/users?database=orders-db',
    )
  })

  it('preserves an existing query string and hash', () => {
    expect(
      withDatabase('/gcp/firestore/query?collection=users%2Falice%2Forders#top', 'orders-db'),
    ).toBe('/gcp/firestore/query?collection=users%2Falice%2Forders&database=orders-db#top')
  })

  it('percent-encodes the database id', () => {
    expect(withDatabase('/gcp/firestore/collections', 'a b')).toBe(
      '/gcp/firestore/collections?database=a%20b',
    )
  })
})
