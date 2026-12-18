import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Alert, Button, Chip, IconButton, Link, Stack, Tooltip } from '@mui/material'
import AddIcon from '@mui/icons-material/Add'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutlined'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import { Link as RouterLink } from 'react-router-dom'
import { deleteCluster, getDataPlane, listClusters, type AlloyDBCluster } from '../../api/gcp/alloydb'
import { useAccount } from '../../context/AccountContext'
import { formatDate } from '../../lib/date'
import { ClusterDialog } from './ClusterDialog'
import { statusColor } from './util'
import { GcpDataTable, type GcpColumn } from '../common/GcpDataTable'
import { GcpPageHeader } from '../common/GcpPageHeader'
import { GcpRowDetail } from '../common/GcpRowDetail'
import { GcpToolbar } from '../common/GcpToolbar'
import { filterRows } from '../common/pagination'

/** AlloyDB clusters across regions, with create, edit and delete. */
export function ClustersPage() {
  const { accountId } = useAccount()
  const queryClient = useQueryClient()
  const [filter, setFilter] = useState('')
  const [selected, setSelected] = useState<string[]>([])
  const [dialogOpen, setDialogOpen] = useState(false)
  const [editing, setEditing] = useState<AlloyDBCluster | undefined>(undefined)

  const clusters = useQuery({
    queryKey: ['gcp', 'alloydb', 'clusters', accountId],
    queryFn: () => listClusters(),
  })
  const dataPlane = useQuery({
    queryKey: ['gcp', 'alloydb', 'dataplane', accountId],
    queryFn: () => getDataPlane(),
  })

  const invalidate = () => void queryClient.invalidateQueries({ queryKey: ['gcp', 'alloydb'] })
  const remove = useMutation({
    mutationFn: (cluster: AlloyDBCluster) =>
      deleteCluster(cluster.location ?? '', cluster.clusterId ?? ''),
    onSuccess: invalidate,
  })

  const openCreate = () => {
    setEditing(undefined)
    setDialogOpen(true)
  }
  const openEdit = (cluster: AlloyDBCluster) => {
    setEditing(cluster)
    setDialogOpen(true)
  }

  const rows = filterRows(clusters.data?.clusters ?? [], filter, (cluster) =>
    [
      cluster.clusterId ?? '',
      cluster.location ?? '',
      cluster.databaseVersion ?? '',
      cluster.clusterType ?? '',
      cluster.state ?? '',
      cluster.displayName ?? '',
    ].join(' '),
  )

  const columns: GcpColumn<AlloyDBCluster>[] = [
    {
      key: 'clusterId',
      header: 'Cluster ID',
      sortable: true,
      sortValue: (cluster) => cluster.clusterId ?? '',
      render: (cluster) => (
        <Link
          component={RouterLink}
          to={`/gcp/alloydb/clusters/${encodeURIComponent(cluster.location ?? '')}/${encodeURIComponent(cluster.clusterId ?? '')}`}
        >
          {cluster.clusterId || cluster.name}
        </Link>
      ),
    },
    {
      key: 'location',
      header: 'Region',
      sortable: true,
      sortValue: (cluster) => cluster.location ?? '',
      render: (cluster) => cluster.location || '—',
    },
    {
      key: 'databaseVersion',
      header: 'Database version',
      sortable: true,
      sortValue: (cluster) => cluster.databaseVersion ?? '',
      render: (cluster) => cluster.databaseVersion || '—',
    },
    {
      key: 'clusterType',
      header: 'Type',
      sortable: true,
      sortValue: (cluster) => cluster.clusterType ?? '',
      render: (cluster) => cluster.clusterType || '—',
    },
    {
      key: 'state',
      header: 'Status',
      sortable: true,
      sortValue: (cluster) => cluster.state ?? '',
      render: (cluster) => (
        <Chip
          size="small"
          label={cluster.state || 'UNKNOWN'}
          color={statusColor(cluster.state)}
        />
      ),
    },
    {
      key: 'created',
      header: 'Created',
      sortable: true,
      sortValue: (cluster) => cluster.createTime ?? null,
      render: (cluster) => formatDate(cluster.createTime),
    },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (cluster) => (
        <>
          <Tooltip title="Edit cluster">
            <span>
              <IconButton
                size="small"
                disabled={remove.isPending}
                onClick={() => openEdit(cluster)}
                aria-label={`Edit ${cluster.clusterId}`}
              >
                <EditOutlinedIcon fontSize="small" />
              </IconButton>
            </span>
          </Tooltip>
          <Tooltip title="Delete cluster">
            <span>
              <IconButton
                size="small"
                disabled={remove.isPending}
                onClick={() => remove.mutate(cluster)}
                aria-label={`Delete ${cluster.clusterId}`}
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
        id="alloydb"
        title="AlloyDB"
        subtitle={`Clusters · project ${accountId || '—'}`}
        actions={
          <Button variant="contained" startIcon={<AddIcon />} onClick={openCreate}>
            Create cluster
          </Button>
        }
      />
      <GcpToolbar
        filter={filter}
        onFilterChange={setFilter}
        filterPlaceholder="Filter clusters"
        onRefresh={() => void clusters.refetch()}
        refreshing={clusters.isFetching}
      />
      {dataPlane.data && (
        <Alert severity={dataPlane.data.mode === 'off' ? 'info' : 'success'} sx={{ mb: 2 }}>
          {dataPlane.data.mode === 'off'
            ? 'AlloyDB is metadata-only here: no PostgreSQL server is started and no IP accepts connections.'
            : `SQL data plane: ${dataPlane.data.mode} (${dataPlane.data.runtime ?? 'managed'}, PostgreSQL ${dataPlane.data.postgresVersion ?? ''}) at ${dataPlane.data.connectionHost ?? dataPlane.data.host ?? ''}:${dataPlane.data.connectionPort ?? dataPlane.data.port ?? ''} — admin ${dataPlane.data.adminUser ?? 'postgres'}/${dataPlane.data.adminPassword ?? 'postgres'}, db ${dataPlane.data.database ?? 'postgres'}`}
        </Alert>
      )}
      {remove.isError && (
        <Alert severity="error" sx={{ mb: 2 }}>
          Delete failed: {(remove.error as Error).message}
        </Alert>
      )}
      <GcpDataTable
        aria-label="AlloyDB clusters"
        columns={columns}
        rows={rows}
        getRowKey={(cluster) => `${cluster.location}/${cluster.clusterId}`}
        loading={clusters.isLoading}
        error={clusters.isError ? 'Failed to load AlloyDB clusters.' : null}
        emptyMessage={
          filter
            ? 'No clusters match the filter.'
            : 'No AlloyDB clusters in this project. Create a cluster to get started.'
        }
        selectable
        selectedKeys={selected}
        onSelectionChange={setSelected}
        renderDetail={(cluster) => <GcpRowDetail row={cluster} />}
        detailTitle={(cluster) => cluster.clusterId ?? cluster.name}
      />
      <ClusterDialog open={dialogOpen} onClose={() => setDialogOpen(false)} cluster={editing} />
    </Stack>
  )
}
