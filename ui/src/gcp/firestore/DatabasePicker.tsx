import { useEffect, useMemo } from 'react'
import { useQuery } from '@tanstack/react-query'
import { MenuItem, TextField } from '@mui/material'
import { DEFAULT_DATABASE, listDatabases } from '../../api/gcp/firestore'
import { useAccount } from '../../context/AccountContext'
import { useFirestoreDatabase } from './database'

/**
 * Database selector for the Firestore console. Firestore projects can hold
 * several databases; every page scopes its API calls to the selected one. The
 * implicit `(default)` database is always offered, even when the Admin list is
 * unavailable.
 */
export function FirestoreDatabasePicker() {
  const { accountId } = useAccount()
  const { database, setDatabase } = useFirestoreDatabase()

  const databases = useQuery({
    queryKey: ['gcp', 'firestore', 'databases', accountId],
    queryFn: listDatabases,
    staleTime: 0,
    retry: false,
  })

  const options = useMemo(() => databases.data?.databases ?? [], [databases.data])
  const available = options.some((option) => option.id === database)

  // A database picked under another project (or deleted) must not keep every
  // page looking at an empty namespace: fall back to the implicit default once
  // the authoritative list has loaded.
  useEffect(() => {
    if (databases.isSuccess && !available) setDatabase(DEFAULT_DATABASE)
  }, [databases.isSuccess, available, setDatabase])

  const items = useMemo(() => {
    const list = options.map((option) => ({ id: option.id, label: option.id }))
    if (!list.some((option) => option.id === database)) {
      list.unshift({ id: database, label: database })
    }
    return list
  }, [options, database])

  return (
    <TextField
      select
      size="small"
      label="Database"
      value={database}
      onChange={(event) => setDatabase(event.target.value)}
      disabled={databases.isLoading && options.length === 0}
      error={databases.isError}
      helperText={databases.isError ? 'Could not list databases; using (default).' : undefined}
      sx={{ minWidth: 200 }}
    >
      {items.map((item) => (
        <MenuItem key={item.id} value={item.id}>
          {item.label}
        </MenuItem>
      ))}
    </TextField>
  )
}
