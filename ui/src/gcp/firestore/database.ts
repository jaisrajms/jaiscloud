import { useCallback } from 'react'
import { useSearchParams } from 'react-router-dom'
import { DEFAULT_DATABASE } from '../../api/gcp/firestore'

/** URL search-param carrying the selected Firestore database. The implicit
 * default is omitted, so existing default-database URLs stay unchanged. */
export const FIRESTORE_DATABASE_PARAM = 'database'

/** Read the selected database from a URL search-param set. */
export function databaseFromParams(params: URLSearchParams): string {
  const value = params.get(FIRESTORE_DATABASE_PARAM)?.trim()
  return value || DEFAULT_DATABASE
}

/**
 * withDatabase appends the selected database to an in-app path, preserving any
 * existing query string and hash. The default database is never appended.
 */
export function withDatabase(path: string, database: string): string {
  if (!database || database === DEFAULT_DATABASE) return path
  const hashIndex = path.indexOf('#')
  const hash = hashIndex >= 0 ? path.slice(hashIndex) : ''
  const base = hashIndex >= 0 ? path.slice(0, hashIndex) : path
  const separator = base.includes('?') ? '&' : '?'
  return `${base}${separator}database=${encodeURIComponent(database)}${hash}`
}

/**
 * useFirestoreDatabase reads the selected database from the URL and exposes a
 * setter that writes it back (removing the param for the default). The URL is
 * the source of truth so links can be shared and refreshed without hidden
 * module state.
 */
export function useFirestoreDatabase(): {
  database: string
  setDatabase: (database: string) => void
} {
  const [params, setParams] = useSearchParams()
  const database = databaseFromParams(params)
  const setDatabase = useCallback(
    (next: string) => {
      const value = next.trim() || DEFAULT_DATABASE
      setParams((prev) => {
        const updated = new URLSearchParams(prev)
        if (value === DEFAULT_DATABASE) updated.delete(FIRESTORE_DATABASE_PARAM)
        else updated.set(FIRESTORE_DATABASE_PARAM, value)
        return updated
      })
    },
    [setParams],
  )
  return { database, setDatabase }
}
