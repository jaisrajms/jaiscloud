import { useEffect, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  Alert,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  IconButton,
  Stack,
  TextField,
  Tooltip,
} from '@mui/material'
import AddIcon from '@mui/icons-material/Add'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutlined'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import {
  createDatabase,
  deleteDatabase,
  listDatabases,
  updateDatabase,
  type CloudSQLDatabase,
} from '../../api/gcp/cloudsql'
import { useAccount } from '../../context/AccountContext'
import { GcpDataTable, type GcpColumn } from '../common/GcpDataTable'
import { GcpToolbar } from '../common/GcpToolbar'
import { filterRows } from '../common/pagination'

export function DatabasesTab({ instance }: { instance: string }) {
  const { accountId } = useAccount()
  const queryClient = useQueryClient()
  const [filter, setFilter] = useState('')
  const [dialogOpen, setDialogOpen] = useState(false)
  const [editing, setEditing] = useState<CloudSQLDatabase | undefined>(undefined)
  const [name, setName] = useState('')
  const [charset, setCharset] = useState('')
  const [collation, setCollation] = useState('')

  const databases = useQuery({
    queryKey: ['gcp', 'cloudsql', 'databases', instance, accountId],
    queryFn: () => listDatabases(instance),
    enabled: Boolean(instance),
  })
  const invalidate = () => void queryClient.invalidateQueries({ queryKey: ['gcp', 'cloudsql'] })

  useEffect(() => {
    if (!dialogOpen) return
    setName(editing?.name ?? '')
    setCharset(editing?.charset ?? '')
    setCollation(editing?.collation ?? '')
  }, [dialogOpen, editing])

  const save = useMutation({
    mutationFn: async (): Promise<unknown> =>
      editing
        ? await updateDatabase(instance, editing.name, { charset: charset || undefined, collation: collation || undefined })
        : await createDatabase(instance, {
            name: name.trim(),
            charset: charset || undefined,
            collation: collation || undefined,
          }),
    onSuccess: () => {
      invalidate()
      setDialogOpen(false)
    },
  })
  const remove = useMutation({
    mutationFn: (database: CloudSQLDatabase) => deleteDatabase(instance, database.name),
    onSuccess: invalidate,
  })

  const openCreate = () => {
    setEditing(undefined)
    setDialogOpen(true)
  }
  const openEdit = (database: CloudSQLDatabase) => {
    setEditing(database)
    setDialogOpen(true)
  }

  const rows = filterRows(databases.data?.databases ?? [], filter, (database) =>
    `${database.name} ${database.charset ?? ''} ${database.collation ?? ''}`,
  )
  const columns: GcpColumn<CloudSQLDatabase>[] = [
    { key: 'name', header: 'Name', sortable: true, sortValue: (d) => d.name, render: (d) => d.name },
    { key: 'charset', header: 'Character set', sortable: true, sortValue: (d) => d.charset ?? '', render: (d) => d.charset || '—' },
    { key: 'collation', header: 'Collation', sortable: true, sortValue: (d) => d.collation ?? '', render: (d) => d.collation || '—' },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (database) => (
        <>
          <Tooltip title="Edit database">
            <span>
              <IconButton size="small" onClick={() => openEdit(database)} aria-label={`Edit ${database.name}`}>
                <EditOutlinedIcon fontSize="small" />
              </IconButton>
            </span>
          </Tooltip>
          <Tooltip title="Delete database">
            <span>
              <IconButton
                size="small"
                disabled={remove.isPending}
                onClick={() => remove.mutate(database)}
                aria-label={`Delete ${database.name}`}
              >
                <DeleteOutlineIcon fontSize="small" />
              </IconButton>
            </span>
          </Tooltip>
        </>
      ),
    },
  ]

  return (
    <Stack>
      <GcpToolbar
        filter={filter}
        onFilterChange={setFilter}
        filterPlaceholder="Filter databases"
        onRefresh={() => void databases.refetch()}
        refreshing={databases.isFetching}
      >
        <Button variant="contained" size="small" startIcon={<AddIcon />} onClick={openCreate}>
          Create database
        </Button>
      </GcpToolbar>
      {remove.isError && (
        <Alert severity="error" sx={{ mb: 2 }}>
          Delete failed.
        </Alert>
      )}
      <GcpDataTable
        aria-label="Cloud SQL databases"
        columns={columns}
        rows={rows}
        getRowKey={(database) => database.name}
        loading={databases.isLoading}
        error={databases.isError ? 'Failed to load databases.' : null}
        emptyMessage={filter ? 'No databases match the filter.' : 'No databases on this instance.'}
      />
      <Dialog open={dialogOpen} onClose={() => setDialogOpen(false)} fullWidth maxWidth="xs">
        <DialogTitle>{editing ? `Edit ${editing.name}` : 'Create database'}</DialogTitle>
        <DialogContent>
          <Stack spacing={2} sx={{ mt: 1 }}>
            {save.isError && (
              <Alert severity="error">Could not save the database: {(save.error as Error).message}</Alert>
            )}
            <TextField
              autoFocus={!editing}
              label="Database name"
              value={name}
              onChange={(event) => setName(event.target.value)}
              disabled={Boolean(editing)}
              fullWidth
            />
            <TextField
              label="Character set (optional)"
              value={charset}
              onChange={(event) => setCharset(event.target.value)}
              placeholder="utf8"
              fullWidth
            />
            <TextField
              label="Collation (optional)"
              value={collation}
              onChange={(event) => setCollation(event.target.value)}
              placeholder="en_US.UTF8"
              fullWidth
            />
          </Stack>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setDialogOpen(false)}>Cancel</Button>
          <Button
            variant="contained"
            disabled={(!editing && !name.trim()) || save.isPending}
            onClick={() => save.mutate()}
          >
            {editing ? 'Save' : 'Create'}
          </Button>
        </DialogActions>
      </Dialog>
    </Stack>
  )
}
