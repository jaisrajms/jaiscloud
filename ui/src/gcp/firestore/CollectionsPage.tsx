import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Button, Link, Stack } from '@mui/material'
import AddIcon from '@mui/icons-material/Add'
import { Link as RouterLink } from 'react-router-dom'
import { listCollections, type Collection } from '../../api/gcp/firestore'
import { useAccount } from '../../context/AccountContext'
import { CreateDocumentDialog } from './CreateDocumentDialog'
import { FirestoreTabs } from './FirestoreTabs'
import { GcpDataTable, type GcpColumn } from '../common/GcpDataTable'
import { GcpPageHeader } from '../common/GcpPageHeader'
import { GcpRowDetail } from '../common/GcpRowDetail'
import { GcpToolbar } from '../common/GcpToolbar'
import { filterRows } from '../common/pagination'
import { FirestoreDatabasePicker } from './DatabasePicker'
import { useFirestoreDatabase, withDatabase } from './database'
import { encodeFirestorePath } from './util'

/** Firestore root collections. Clicking a collection browses its documents. */
export function CollectionsPage() {
  const { accountId } = useAccount()
  const { database } = useFirestoreDatabase()
  const [createOpen, setCreateOpen] = useState(false)
  const [filter, setFilter] = useState('')
  const [selected, setSelected] = useState<string[]>([])

  const collections = useQuery({
    queryKey: ['gcp', 'firestore', 'collections', accountId, database],
    queryFn: () => listCollections({ database }),
  })

  const rows = filterRows(collections.data?.collections ?? [], filter, (collection) => collection.id)

  const columns: GcpColumn<Collection>[] = [
    {
      key: 'id',
      header: 'Collection ID',
      sortable: true,
      sortValue: (collection) => collection.id,
      render: (collection) => (
        <Link
          component={RouterLink}
          to={withDatabase(
            `/gcp/firestore/collections/${encodeFirestorePath(collection.id)}`,
            database,
          )}
        >
          {collection.id}
        </Link>
      ),
    },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (collection) => (
        <Link
          component={RouterLink}
          to={withDatabase(
            `/gcp/firestore/query?collection=${encodeURIComponent(collection.id)}`,
            database,
          )}
          aria-label={`Query collection ${collection.id}`}
        >
          Query
        </Link>
      ),
    },
  ]

  return (
    <Stack>
      <GcpPageHeader
        id="firestore"
        title="Firestore"
        subtitle={`Collections · project ${accountId || '—'} · database ${database}`}
        actions={
          <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
            <FirestoreDatabasePicker />
            <Button variant="contained" startIcon={<AddIcon />} onClick={() => setCreateOpen(true)}>
              Create document
            </Button>
          </Stack>
        }
      >
        <FirestoreTabs />
      </GcpPageHeader>

      <GcpToolbar
        filter={filter}
        onFilterChange={setFilter}
        filterPlaceholder="Filter collections"
        onRefresh={() => void collections.refetch()}
        refreshing={collections.isFetching}
      />

      <GcpDataTable
        aria-label="Collections"
        columns={columns}
        rows={rows}
        getRowKey={(collection) => collection.id}
        loading={collections.isLoading}
        error={collections.isError ? 'Failed to load collections.' : null}
        emptyMessage={
          filter
            ? 'No collections match the filter.'
            : 'No collections in this project. Create a document to add one.'
        }
        selectable
        selectedKeys={selected}
        onSelectionChange={setSelected}
        renderDetail={(collection) => <GcpRowDetail row={collection} />}
        detailTitle={(collection) => collection.id}
      />

      <CreateDocumentDialog open={createOpen} onClose={() => setCreateOpen(false)} />
    </Stack>
  )
}
