import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Alert, Button, Chip, IconButton, Stack, Tooltip, Typography } from '@mui/material'
import AddIcon from '@mui/icons-material/Add'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutlined'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import {
  deleteInstance,
  listInstances,
  type AlloyDBInstance,
} from '../../api/gcp/alloydb'
import { useAccount } from '../../context/AccountContext'
import { InstanceDialog } from './InstanceDialog'
import { cpuCount, instanceIP, statusColor } from './util'
import { GcpDataTable, type GcpColumn } from '../common/GcpDataTable'
import { GcpToolbar } from '../common/GcpToolbar'
import { filterRows } from '../common/pagination'

export function InstancesTab({ location, cluster }: { location: string; cluster: string }) {
  const { accountId } = useAccount()
  const queryClient = useQueryClient()
  const [filter, setFilter] = useState('')
  const [dialogOpen, setDialogOpen] = useState(false)
  const [editing, setEditing] = useState<AlloyDBInstance | undefined>(undefined)

  const instances = useQuery({
    queryKey: ['gcp', 'alloydb', 'instances', location, cluster, accountId],
    queryFn: () => listInstances(location, cluster),
    enabled: Boolean(location && cluster),
  })
  const invalidate = () => void queryClient.invalidateQueries({ queryKey: ['gcp', 'alloydb'] })
  const remove = useMutation({
    mutationFn: (instance: AlloyDBInstance) =>
      deleteInstance(location, cluster, instance.instanceId ?? ''),
    onSuccess: invalidate,
  })

  const openCreate = () => {
    setEditing(undefined)
    setDialogOpen(true)
  }
  const openEdit = (instance: AlloyDBInstance) => {
    setEditing(instance)
    setDialogOpen(true)
  }

  const rows = filterRows(instances.data?.instances ?? [], filter, (instance) =>
    [
      instance.instanceId ?? '',
      instance.displayName ?? '',
      instance.instanceType ?? '',
      instance.state ?? '',
      instance.ipAddress ?? '',
    ].join(' '),
  )

  const columns: GcpColumn<AlloyDBInstance>[] = [
    {
      key: 'instanceId',
      header: 'Instance ID',
      sortable: true,
      sortValue: (instance) => instance.instanceId ?? '',
      render: (instance) => (
        <Typography variant="body2">{instance.instanceId || instance.name}</Typography>
      ),
    },
    {
      key: 'instanceType',
      header: 'Type',
      sortable: true,
      sortValue: (instance) => instance.instanceType ?? '',
      render: (instance) => instance.instanceType || '—',
    },
    {
      key: 'state',
      header: 'Status',
      sortable: true,
      sortValue: (instance) => instance.state ?? '',
      render: (instance) => (
        <Chip size="small" label={instance.state || 'UNKNOWN'} color={statusColor(instance.state)} />
      ),
    },
    {
      key: 'cpu',
      header: 'vCPU',
      sortable: true,
      sortValue: (instance) => cpuCount(instance),
      render: (instance) => cpuCount(instance),
    },
    {
      key: 'availability',
      header: 'Availability',
      sortable: true,
      sortValue: (instance) => instance.availabilityType ?? '',
      render: (instance) => instance.availabilityType || '—',
    },
    {
      key: 'ip',
      header: 'Private IP',
      sortable: true,
      sortValue: (instance) => instance.ipAddress ?? '',
      render: (instance) => (
        <Typography variant="body2" sx={{ fontFamily: 'monospace' }}>
          {instanceIP(instance)}
        </Typography>
      ),
    },
    {
      key: 'publicIp',
      header: 'Public IP',
      sortable: true,
      sortValue: (instance) => instance.publicIpAddress ?? '',
      render: (instance) => (
        <Typography variant="body2" sx={{ fontFamily: 'monospace' }}>
          {instance.publicIpAddress || '—'}
        </Typography>
      ),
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
                disabled={remove.isPending}
                onClick={() => openEdit(instance)}
                aria-label={`Edit ${instance.instanceId}`}
              >
                <EditOutlinedIcon fontSize="small" />
              </IconButton>
            </span>
          </Tooltip>
          <Tooltip title="Delete instance">
            <span>
              <IconButton
                size="small"
                disabled={remove.isPending}
                onClick={() => remove.mutate(instance)}
                aria-label={`Delete ${instance.instanceId}`}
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
        filterPlaceholder="Filter instances"
        onRefresh={() => void instances.refetch()}
        refreshing={instances.isFetching}
      >
        <Button variant="contained" size="small" startIcon={<AddIcon />} onClick={openCreate}>
          Create instance
        </Button>
      </GcpToolbar>
      {remove.isError && (
        <Alert severity="error" sx={{ mb: 2 }}>
          Delete failed: {(remove.error as Error).message}
        </Alert>
      )}
      <GcpDataTable
        aria-label="AlloyDB instances"
        columns={columns}
        rows={rows}
        getRowKey={(instance) => instance.instanceId ?? instance.name}
        loading={instances.isLoading}
        error={instances.isError ? 'Failed to load instances.' : null}
        emptyMessage={filter ? 'No instances match the filter.' : 'No instances in this cluster.'}
      />
      <InstanceDialog
        open={dialogOpen}
        onClose={() => setDialogOpen(false)}
        location={location}
        cluster={cluster}
        instance={editing}
      />
    </Stack>
  )
}
