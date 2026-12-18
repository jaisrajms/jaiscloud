import { useEffect, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  Alert,
  Button,
  Chip,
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
  type AlloyDBUser,
} from '../../api/gcp/alloydb'
import { useAccount } from '../../context/AccountContext'
import { GcpDataTable, type GcpColumn } from '../common/GcpDataTable'
import { GcpToolbar } from '../common/GcpToolbar'
import { filterRows } from '../common/pagination'

const USER_TYPES = ['ALLOYDB_BUILT_IN', 'ALLOYDB_IAM_USER']

function parseRoles(input: string): string[] {
  return input
    .split(',')
    .map((role) => role.trim())
    .filter(Boolean)
}

export function UsersTab({ location, cluster }: { location: string; cluster: string }) {
  const { accountId } = useAccount()
  const queryClient = useQueryClient()
  const [filter, setFilter] = useState('')
  const [dialogOpen, setDialogOpen] = useState(false)
  const [editing, setEditing] = useState<AlloyDBUser | undefined>(undefined)
  const [userId, setUserId] = useState('')
  const [userType, setUserType] = useState('ALLOYDB_BUILT_IN')
  const [rolesText, setRolesText] = useState('')
  const [password, setPassword] = useState('')

  const users = useQuery({
    queryKey: ['gcp', 'alloydb', 'users', location, cluster, accountId],
    queryFn: () => listUsers(location, cluster),
    enabled: Boolean(location && cluster),
  })
  const invalidate = () => void queryClient.invalidateQueries({ queryKey: ['gcp', 'alloydb'] })

  useEffect(() => {
    if (!dialogOpen) return
    setUserId(editing?.userId ?? '')
    setUserType(editing?.userType ?? 'ALLOYDB_BUILT_IN')
    setRolesText((editing?.databaseRoles ?? []).join(', '))
    setPassword('')
  }, [dialogOpen, editing])

  const save = useMutation({
    mutationFn: () => {
      const databaseRoles = parseRoles(rolesText)
      if (editing) {
        return updateUser(location, cluster, editing.userId ?? '', {
          userType,
          databaseRoles,
          updateMask: 'userType,databaseRoles',
        })
      }
      return createUser(location, cluster, {
        userId: userId.trim(),
        userType,
        databaseRoles,
        password: password || undefined,
      })
    },
    onSuccess: () => {
      invalidate()
      setDialogOpen(false)
    },
  })
  const remove = useMutation({
    mutationFn: (user: AlloyDBUser) => deleteUser(location, cluster, user.userId ?? ''),
    onSuccess: invalidate,
  })

  const openCreate = () => {
    setEditing(undefined)
    setDialogOpen(true)
  }
  const openEdit = (user: AlloyDBUser) => {
    setEditing(user)
    setDialogOpen(true)
  }

  const rows = filterRows(users.data?.users ?? [], filter, (user) =>
    `${user.userId ?? ''} ${user.userType ?? ''} ${(user.databaseRoles ?? []).join(' ')}`,
  )
  const columns: GcpColumn<AlloyDBUser>[] = [
    {
      key: 'userId',
      header: 'User ID',
      sortable: true,
      sortValue: (user) => user.userId ?? '',
      render: (user) => user.userId || user.name,
    },
    {
      key: 'userType',
      header: 'Type',
      sortable: true,
      sortValue: (user) => user.userType ?? '',
      render: (user) => user.userType || '—',
    },
    {
      key: 'roles',
      header: 'Database roles',
      sortable: true,
      sortValue: (user) => (user.databaseRoles ?? []).join(','),
      render: (user) =>
        (user.databaseRoles ?? []).length > 0 ? (
          <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: 'wrap' }}>
            {(user.databaseRoles ?? []).map((role) => (
              <Chip key={role} size="small" label={role} />
            ))}
          </Stack>
        ) : (
          '—'
        ),
    },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (user) => (
        <>
          <Tooltip title="Edit user">
            <span>
              <IconButton
                size="small"
                disabled={remove.isPending}
                onClick={() => openEdit(user)}
                aria-label={`Edit ${user.userId}`}
              >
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
                aria-label={`Delete ${user.userId}`}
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
          Delete failed: {(remove.error as Error).message}
        </Alert>
      )}
      <GcpDataTable
        aria-label="AlloyDB users"
        columns={columns}
        rows={rows}
        getRowKey={(user) => user.userId ?? user.name}
        loading={users.isLoading}
        error={users.isError ? 'Failed to load users.' : null}
        emptyMessage={filter ? 'No users match the filter.' : 'No users in this cluster.'}
      />
      <Dialog open={dialogOpen} onClose={() => setDialogOpen(false)} fullWidth maxWidth="xs">
        <DialogTitle>{editing ? `Edit ${editing.userId}` : 'Create user'}</DialogTitle>
        <DialogContent>
          <Stack spacing={2} sx={{ mt: 1 }}>
            {save.isError && (
              <Alert severity="error">
                Could not save the user: {(save.error as Error).message}
              </Alert>
            )}
            <TextField
              autoFocus={!editing}
              label="User ID"
              value={userId}
              onChange={(event) => setUserId(event.target.value)}
              disabled={Boolean(editing)}
              fullWidth
            />
            <TextField
              select
              label="User type"
              value={userType}
              onChange={(event) => setUserType(event.target.value)}
              fullWidth
            >
              {USER_TYPES.map((value) => (
                <MenuItem key={value} value={value}>
                  {value}
                </MenuItem>
              ))}
            </TextField>
            <TextField
              label="Database roles"
              value={rolesText}
              onChange={(event) => setRolesText(event.target.value)}
              placeholder="alloydbsuperuser"
              helperText="Comma-separated role names."
              fullWidth
            />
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
            disabled={(!editing && !userId.trim()) || save.isPending}
            onClick={() => save.mutate()}
          >
            {editing ? 'Save' : 'Create'}
          </Button>
        </DialogActions>
      </Dialog>
    </Stack>
  )
}
