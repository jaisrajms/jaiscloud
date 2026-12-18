import { useState, type ReactNode } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  Alert,
  Box,
  Button,
  Chip,
  CircularProgress,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  Divider,
  Typography,
} from '@mui/material'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutlined'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import { useNavigate, useParams } from 'react-router-dom'
import {
  deleteCluster,
  getCluster,
  listOperations,
} from '../../api/gcp/alloydb'
import { useAccount } from '../../context/AccountContext'
import { formatDate } from '../../lib/date'
import { ClusterDialog } from './ClusterDialog'
import { InstancesTab } from './InstancesTab'
import { OperationsTable } from './OperationsTable'
import { UsersTab } from './UsersTab'
import { belongsToCluster, formatLabels, statusColor } from './util'
import { GcpPageHeader } from '../common/GcpPageHeader'
import { GcpTabs } from '../common/GcpTabs'

type TabKey = 'instances' | 'users' | 'operations'

const TABS: { value: TabKey; label: string }[] = [
  { value: 'instances', label: 'Instances' },
  { value: 'users', label: 'Users' },
  { value: 'operations', label: 'Operations' },
]

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <Box>
      <Typography variant="caption" color="text.secondary">
        {label}
      </Typography>
      <Typography variant="body2" sx={{ overflowWrap: 'anywhere' }}>
        {children || '—'}
      </Typography>
    </Box>
  )
}

function mapString(value: unknown): string {
  return typeof value === 'string' ? value : ''
}

/** A single AlloyDB cluster: metadata and its instances, users and operations. */
export function ClusterDetailPage() {
  const { location = '', cluster = '' } = useParams()
  const { accountId } = useAccount()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const [tab, setTab] = useState<TabKey>('instances')
  const [editOpen, setEditOpen] = useState(false)
  const [deleteOpen, setDeleteOpen] = useState(false)

  const detail = useQuery({
    queryKey: ['gcp', 'alloydb', 'cluster', location, cluster, accountId],
    queryFn: () => getCluster(location, cluster),
    enabled: Boolean(location && cluster),
  })
  const operations = useQuery({
    queryKey: ['gcp', 'alloydb', 'operations', location, accountId],
    queryFn: () => listOperations(location),
    enabled: Boolean(location),
  })

  const invalidate = () => void queryClient.invalidateQueries({ queryKey: ['gcp', 'alloydb'] })
  const remove = useMutation({
    mutationFn: () => deleteCluster(location, cluster),
    onSuccess: () => {
      invalidate()
      navigate('/gcp/alloydb/clusters')
    },
  })

  const data = detail.data
  const clusterOperations = (operations.data?.operations ?? []).filter((operation) =>
    belongsToCluster(operation, location, cluster),
  )

  const network = mapString(data?.networkConfig?.network)
  const encryptionType = mapString(data?.encryptionInfo?.encryptionType)
  const backupInfo = data?.continuousBackupInfo
  const backupEnabled = backupInfo && (backupInfo.enabledTime || backupInfo.schedule)

  return (
    <Box>
      <GcpPageHeader
        id="alloydb"
        title={cluster}
        subtitle={`AlloyDB cluster · project ${accountId || '—'}`}
        backTo="/gcp/alloydb/clusters"
        backAriaLabel="Back to clusters"
        actions={
          <>
            <Button
              variant="outlined"
              startIcon={<EditOutlinedIcon />}
              disabled={!data}
              onClick={() => setEditOpen(true)}
            >
              Edit
            </Button>
            <Button
              variant="outlined"
              color="error"
              startIcon={<DeleteOutlineIcon />}
              disabled={remove.isPending}
              onClick={() => setDeleteOpen(true)}
            >
              Delete
            </Button>
          </>
        }
      />

      {detail.isError && <Alert severity="error">Failed to load the AlloyDB cluster.</Alert>}
      {detail.isLoading && (
        <Box sx={{ display: 'flex', justifyContent: 'center', py: 6 }}>
          <CircularProgress />
        </Box>
      )}
      {remove.isError && (
        <Alert severity="error" sx={{ mb: 2 }}>
          Delete failed: {(remove.error as Error).message}
        </Alert>
      )}

      {data && (
        <>
          <Box
            sx={{
              display: 'grid',
              gridTemplateColumns: { xs: '1fr', sm: 'repeat(2, 1fr)', md: 'repeat(3, 1fr)' },
              gap: 2,
              mb: 3,
            }}
          >
            <Field label="Status">
              <Chip size="small" label={data.state || 'UNKNOWN'} color={statusColor(data.state)} />
            </Field>
            <Field label="Database version">{data.databaseVersion}</Field>
            <Field label="Cluster type">{data.clusterType}</Field>
            <Field label="Region">{data.location || location}</Field>
            <Field label="Display name">{data.displayName}</Field>
            <Field label="Network">
              <Box component="span" sx={{ fontFamily: 'monospace' }}>
                {network}
              </Box>
            </Field>
            <Field label="Encryption">{encryptionType}</Field>
            <Field label="Continuous backup">
              {backupEnabled ? 'Enabled' : backupInfo ? 'Configured' : ''}
            </Field>
            <Field label="Created">{formatDate(data.createTime)}</Field>
            <Field label="Updated">{formatDate(data.updateTime)}</Field>
            <Field label="Cluster UID">
              <Box component="span" sx={{ fontFamily: 'monospace' }}>
                {data.uid}
              </Box>
            </Field>
            <Field label="Labels">{formatLabels(data.labels)}</Field>
            <Field label="Annotations">{formatLabels(data.annotations)}</Field>
          </Box>

          {data.encryptionInfo && (
            <>
              <Divider sx={{ mb: 2 }} />
              <Typography variant="subtitle1" sx={{ mb: 1 }}>
                Encryption info
              </Typography>
              <Box
                component="pre"
                sx={{
                  m: 0,
                  mb: 3,
                  p: 2,
                  borderRadius: 2,
                  border: '1px solid',
                  borderColor: 'divider',
                  bgcolor: 'action.hover',
                  overflow: 'auto',
                  fontSize: 12,
                }}
              >
                {JSON.stringify(data.encryptionInfo, null, 2)}
              </Box>
            </>
          )}

          <Divider sx={{ my: 3 }} />
          <GcpTabs
            tabs={TABS}
            value={tab}
            onChange={(next) => setTab(next as TabKey)}
            aria-label="AlloyDB cluster resources"
          />
          {tab === 'instances' && <InstancesTab location={location} cluster={cluster} />}
          {tab === 'users' && <UsersTab location={location} cluster={cluster} />}
          {tab === 'operations' && (
            <OperationsTable
              operations={clusterOperations}
              loading={operations.isLoading}
              error={operations.isError ? 'Failed to load operations.' : null}
              emptyMessage="No operations recorded for this cluster."
              ariaLabel="AlloyDB cluster operations"
            />
          )}
        </>
      )}

      <ClusterDialog open={editOpen} onClose={() => setEditOpen(false)} cluster={data} />

      <Dialog open={deleteOpen} onClose={() => setDeleteOpen(false)} fullWidth maxWidth="xs">
        <DialogTitle>Delete cluster</DialogTitle>
        <DialogContent>
          Permanently delete <strong>{cluster}</strong> and its instances and users?
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setDeleteOpen(false)}>Cancel</Button>
          <Button
            color="error"
            variant="contained"
            disabled={remove.isPending}
            onClick={() => remove.mutate()}
          >
            Delete
          </Button>
        </DialogActions>
      </Dialog>
    </Box>
  )
}
