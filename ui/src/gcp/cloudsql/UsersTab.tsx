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
  MenuItem,
  Stack,
  TextField,
  Tooltip,
} from '@mui/material'
import AddIcon from '@mui/icons-material/Add'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutlined'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import {
  createUser,
  deleteUser,
  listUsers,
  updateUser,
  type CloudSQLUser,
} from '../../api/gcp/cloudsql'
import { useAccount } from '../../context/AccountContext'
import { GcpDataTable, type GcpColumn } from '../common/GcpDataTable'
import { GcpToolbar } from '../common/GcpToolbar'
import { filterRows } from '../common/pagination'

const USER_TYPES = ['BUILT_IN', 'CLOUD_IAM_USER', 'CLOUD_IAM_SERVICE_ACCOUNT']

export function UsersTab({ instance }: { instance: string }) {
  const { accountId } = useAccount()
  const queryClient = useQueryClient()
  const [filter, setFilter] = useState('')
  const [dialogOpen, setDialogOpen] = useState(false)
  const [editing, setEditing] = useState<CloudSQLUser | undefined>(undefined)
  const [name, setName] = useState('')
  const [host, setHost] = useState('%')
  const [type, setType] = useState('BUILT_IN')
  const [password, setPassword] = useState('')

  const users = useQuery({
    queryKey: ['gcp', 'cloudsql', 'users', instance, accountId],
    queryFn: () => listUsers(instance),
    enabled: Boolean(instance),
  })
  const invalidate = () => void queryClient.invalidateQueries({ queryKey: ['gcp', 'cloudsql'] })

  useEffect(() => {
    if (!dialogOpen) return
    setName(editing?.name ?? '')
    setHost(editing?.host ?? '%')
    setType(editing?.type ?? 'BUILT_IN')
    setPassword('')
  }, [dialogOpen, editing])

  const save = useMutation({
    mutationFn: async (): Promise<unknown> =>
      editing
        ? await updateUser(instance, editing.name, {
            name: editing.name,
            host: editing.host ?? host,
            type,
          })
        : await createUser(instance, {
            name: name.trim(),
            host: host.trim() || '%',
            type,
            password: password || undefined,
          }),
    onSuccess: () => {
      invalidate()
      setDialogOpen(false)
    },
  })
  const remove = useMutation({
    mutationFn: (user: CloudSQLUser) => deleteUser(instance, user.name, user.host),
    onSuccess: invalidate,
  })

  const openCreate = () => {
    setEditing(undefined)
    setDialogOpen(true)
  }
  const openEdit = (user: CloudSQLUser) => {
    setEditing(user)
    setDialogOpen(true)
  }

  const rows = filterRows(users.data?.users ?? [], filter, (user) =>
    `${user.name} ${user.host ?? ''} ${user.type ?? ''}`,
  )
  const columns: GcpColumn<CloudSQLUser>[] = [
    { key: 'name', header: 'Name', sortable: true, sortValue: (u) => u.name, render: (u) => u.name },
    { key: 'host', header: 'Host', sortable: true, sortValue: (u) => u.host ?? '', render: (u) => u.host || '—' },
    { key: 'type', header: 'Type', sortable: true, sortValue: (u) => u.type ?? '', render: (u) => u.type || '—' },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (user) => (
        <>
          <Tooltip title="Edit user">
            <span>
              <IconButton size="small" onClick={() => openEdit(user)} aria-label={`Edit ${user.name}`}>
                <EditOutlinedIcon fontSize="small" />
              </IconButton>
            </span>
          </Tooltip>
          <Tooltip title="Delete user">
            <span>
              <IconButton
                size="small"
                disabled={remove.isPending}
                onClick={() => remove.mutate(user)}
                aria-label={`Delete ${user.name}`}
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
        filterPlaceholder="Filter users"
        onRefresh={() => void users.refetch()}
        refreshing={users.isFetching}
      >
        <Button variant="contained" size="small" startIcon={<AddIcon />} onClick={openCreate}>
          Create user
        </Button>
      </GcpToolbar>
      {remove.isError && (
        <Alert severity="error" sx={{ mb: 2 }}>
          Delete failed.
        </Alert>
      )}
      <GcpDataTable
        aria-label="Cloud SQL users"
        columns={columns}
        rows={rows}
        getRowKey={(user) => `${user.name}/${user.host ?? ''}`}
        loading={users.isLoading}
        error={users.isError ? 'Failed to load users.' : null}
        emptyMessage={filter ? 'No users match the filter.' : 'No users on this instance.'}
      />
      <Dialog open={dialogOpen} onClose={() => setDialogOpen(false)} fullWidth maxWidth="xs">
        <DialogTitle>{editing ? `Edit ${editing.name}` : 'Create user'}</DialogTitle>
        <DialogContent>
          <Stack spacing={2} sx={{ mt: 1 }}>
            {save.isError && (
              <Alert severity="error">Could not save the user: {(save.error as Error).message}</Alert>
            )}
            <TextField
              autoFocus={!editing}
              label="User name"
              value={name}
              onChange={(event) => setName(event.target.value)}
              disabled={Boolean(editing)}
              fullWidth
            />
            <TextField
              label="Host"
              value={host}
              onChange={(event) => setHost(event.target.value)}
              disabled={Boolean(editing)}
              placeholder="%"
              fullWidth
            />
            <TextField
              select
              label="User type"
              value={type}
              onChange={(event) => setType(event.target.value)}
              fullWidth
            >
              {USER_TYPES.map((value) => (
                <MenuItem key={value} value={value}>
                  {value}
                </MenuItem>
              ))}
            </TextField>
            {!editing && (
              <TextField
                type="password"
                label="Password (optional)"
                value={password}
                onChange={(event) => setPassword(event.target.value)}
                helperText="Accepted but never stored or echoed by the emulator."
                fullWidth
              />
            )}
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
