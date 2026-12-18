import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  Alert,
  Button,
  Chip,
  IconButton,
  Link,
  Stack,
  Tooltip,
  Typography,
} from '@mui/material'
import AddIcon from '@mui/icons-material/Add'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutlined'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import RestartAltIcon from '@mui/icons-material/RestartAlt'
import { Link as RouterLink } from 'react-router-dom'
import {
  deleteInstance,
  listInstances,
  restartInstance,
  type CloudSQLInstance,
} from '../../api/gcp/cloudsql'
import { useAccount } from '../../context/AccountContext'
import { formatDate } from '../../lib/date'
import { InstanceDialog } from './InstanceDialog'
import { statusColor } from './util'
import { GcpDataTable, type GcpColumn } from '../common/GcpDataTable'
import { GcpPageHeader } from '../common/GcpPageHeader'
import { GcpRowDetail } from '../common/GcpRowDetail'
import { GcpToolbar } from '../common/GcpToolbar'
import { filterRows } from '../common/pagination'

/** Cloud SQL instances in the project, with create, edit, restart and delete. */
export function InstancesPage() {
  const { accountId } = useAccount()
  const queryClient = useQueryClient()
  const [filter, setFilter] = useState('')
  const [selected, setSelected] = useState<string[]>([])
  const [dialogOpen, setDialogOpen] = useState(false)
  const [editing, setEditing] = useState<CloudSQLInstance | undefined>(undefined)

  const instances = useQuery({
    queryKey: ['gcp', 'cloudsql', 'instances', accountId],
    queryFn: listInstances,
  })

  const invalidate = () => void queryClient.invalidateQueries({ queryKey: ['gcp', 'cloudsql'] })

  const remove = useMutation({
    mutationFn: (instance: CloudSQLInstance) => deleteInstance(instance.name),
    onSuccess: invalidate,
  })
  const restart = useMutation({
    mutationFn: (instance: CloudSQLInstance) => restartInstance(instance.name),
    onSuccess: invalidate,
  })
  const busy = remove.isPending || restart.isPending

  const openCreate = () => {
    setEditing(undefined)
    setDialogOpen(true)
  }
  const openEdit = (instance: CloudSQLInstance) => {
    setEditing(instance)
    setDialogOpen(true)
  }

  const rows = filterRows(instances.data?.instances ?? [], filter, (instance) =>
    [
      instance.name,
      instance.databaseVersion ?? '',
      instance.region ?? '',
      instance.tier ?? '',
      instance.state ?? '',
      instance.connectionName ?? '',
    ].join(' '),
  )

  const columns: GcpColumn<CloudSQLInstance>[] = [
    {
      key: 'name',
      header: 'Instance ID',
      sortable: true,
      sortValue: (instance) => instance.name,
      render: (instance) => (
        <Link
          component={RouterLink}
          to={`/gcp/cloudsql/instances/${encodeURIComponent(instance.name)}`}
        >
          {instance.name}
        </Link>
      ),
    },
    {
      key: 'databaseVersion',
      header: 'Database version',
      sortable: true,
      sortValue: (instance) => instance.databaseVersion ?? '',
      render: (instance) => instance.databaseVersion || '—',
    },
    {
      key: 'region',
      header: 'Region',
      sortable: true,
      sortValue: (instance) => instance.region ?? '',
      render: (instance) => instance.region || '—',
    },
    {
      key: 'tier',
      header: 'Tier',
      sortable: true,
      sortValue: (instance) => instance.tier ?? '',
      render: (instance) => instance.tier || '—',
    },
    {
      key: 'state',
      header: 'Status',
      sortable: true,
      sortValue: (instance) => instance.state ?? '',
      render: (instance) => (
        <Chip
          size="small"
          label={instance.state || 'UNKNOWN'}
          color={statusColor(instance.state)}
        />
      ),
    },
    {
      key: 'connectionName',
      header: 'Connection name',
      sortable: true,
      sortValue: (instance) => instance.connectionName ?? '',
      render: (instance) => (
        <Typography variant="body2" sx={{ fontFamily: 'monospace', overflowWrap: 'anywhere' }}>
          {instance.connectionName || '—'}
        </Typography>
      ),
    },
    {
      key: 'created',
      header: 'Created',
      sortable: true,
      sortValue: (instance) => instance.createTime ?? null,
      render: (instance) => formatDate(instance.createTime),
    },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (instance) => (
        <>
          <Tooltip title="Edit instance">
            <span>
              <IconButton
                size="small"
                disabled={busy}
                onClick={() => openEdit(instance)}
                aria-label={`Edit ${instance.name}`}
              >
                <EditOutlinedIcon fontSize="small" />
              </IconButton>
            </span>
          </Tooltip>
          <Tooltip title="Restart instance">
            <span>
              <IconButton
                size="small"
                disabled={busy}
                onClick={() => restart.mutate(instance)}
                aria-label={`Restart ${instance.name}`}
              >
                <RestartAltIcon fontSize="small" />
              </IconButton>
            </span>
          </Tooltip>
          <Tooltip title="Delete instance">
            <span>
              <IconButton
                size="small"
                disabled={busy}
                onClick={() => remove.mutate(instance)}
                aria-label={`Delete ${instance.name}`}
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
      <GcpPageHeader
        id="cloudsql"
        title="Cloud SQL"
        subtitle={`Instances · project ${accountId || '—'}`}
        actions={
          <Button variant="contained" startIcon={<AddIcon />} onClick={openCreate}>
            Create instance
          </Button>
        }
      />

      <GcpToolbar
        filter={filter}
        onFilterChange={setFilter}
        filterPlaceholder="Filter instances"
        onRefresh={() => void instances.refetch()}
        refreshing={instances.isFetching}
      />

      {restart.isError && (
        <Alert severity="error" sx={{ mb: 2 }}>
          Restart failed.
        </Alert>
      )}
      {remove.isError && (
        <Alert severity="error" sx={{ mb: 2 }}>
          Delete failed.
        </Alert>
      )}

      <GcpDataTable
        aria-label="Cloud SQL instances"
        columns={columns}
        rows={rows}
        getRowKey={(instance) => instance.name}
        loading={instances.isLoading}
        error={instances.isError ? 'Failed to load Cloud SQL instances.' : null}
        emptyMessage={
          filter
            ? 'No instances match the filter.'
            : 'No Cloud SQL instances in this project. Create an instance to get started.'
        }
        selectable
        selectedKeys={selected}
        onSelectionChange={setSelected}
        renderDetail={(instance) => <GcpRowDetail row={instance} />}
        detailTitle={(instance) => instance.name}
      />

      <InstanceDialog
        open={dialogOpen}
        onClose={() => setDialogOpen(false)}
        instance={editing}
      />
    </Stack>
  )
}
