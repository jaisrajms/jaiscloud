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
import RestartAltIcon from '@mui/icons-material/RestartAlt'
import { useNavigate, useParams } from 'react-router-dom'
import {
  deleteInstance,
  getInstance,
  listOperations,
  restartInstance,
} from '../../api/gcp/cloudsql'
import { useAccount } from '../../context/AccountContext'
import { formatDate } from '../../lib/date'
import { DatabasesTab } from './DatabasesTab'
import { InstanceDialog } from './InstanceDialog'
import { OperationsTable } from './OperationsTable'
import { SslCertsTab } from './SslCertsTab'
import { UsersTab } from './UsersTab'
import { primaryIP, statusColor } from './util'
import { GcpPageHeader } from '../common/GcpPageHeader'
import { GcpTabs } from '../common/GcpTabs'

type TabKey = 'databases' | 'users' | 'sslCerts' | 'operations'

const TABS: { value: TabKey; label: string }[] = [
  { value: 'databases', label: 'Databases' },
  { value: 'users', label: 'Users' },
  { value: 'sslCerts', label: 'SSL certificates' },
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

/** A single Cloud SQL instance: metadata, settings and child resources. */
export function InstanceDetailPage() {
  const { instance = '' } = useParams()
  const { accountId } = useAccount()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const [tab, setTab] = useState<TabKey>('databases')
  const [editOpen, setEditOpen] = useState(false)
  const [deleteOpen, setDeleteOpen] = useState(false)

  const detail = useQuery({
    queryKey: ['gcp', 'cloudsql', 'instance', instance, accountId],
    queryFn: () => getInstance(instance),
    enabled: Boolean(instance),
  })
  const operations = useQuery({
    queryKey: ['gcp', 'cloudsql', 'operations', accountId],
    queryFn: listOperations,
    enabled: Boolean(instance),
  })

  const invalidate = () => void queryClient.invalidateQueries({ queryKey: ['gcp', 'cloudsql'] })
  const restart = useMutation({
    mutationFn: () => restartInstance(instance),
    onSuccess: invalidate,
  })
  const remove = useMutation({
    mutationFn: () => deleteInstance(instance),
    onSuccess: () => {
      invalidate()
      navigate('/gcp/cloudsql/instances')
    },
  })

  const data = detail.data
  const instanceOperations = (operations.data?.operations ?? []).filter(
    (operation) => operation.targetId === instance,
  )
  const busy = restart.isPending || remove.isPending

  return (
    <Box>
      <GcpPageHeader
        id="cloudsql"
        title={instance}
        subtitle={`Cloud SQL instance · project ${accountId || '—'}`}
        backTo="/gcp/cloudsql/instances"
        backAriaLabel="Back to instances"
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
              startIcon={<RestartAltIcon />}
              disabled={busy || !data}
              onClick={() => restart.mutate()}
            >
              Restart
            </Button>
            <Button
              variant="outlined"
              color="error"
              startIcon={<DeleteOutlineIcon />}
              disabled={busy}
              onClick={() => setDeleteOpen(true)}
            >
              Delete
            </Button>
          </>
        }
      />

      {detail.isError && <Alert severity="error">Failed to load the Cloud SQL instance.</Alert>}
      {detail.isLoading && (
        <Box sx={{ display: 'flex', justifyContent: 'center', py: 6 }}>
          <CircularProgress />
        </Box>
      )}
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
            <Field label="Region">{data.region}</Field>
            <Field label="Tier">{data.tier}</Field>
            <Field label="Availability">{data.availabilityType}</Field>
            <Field label="Storage">{data.dataDiskSizeGb ? `${data.dataDiskSizeGb} GB` : ''}</Field>
            <Field label="Connection name">
              <Box component="span" sx={{ fontFamily: 'monospace' }}>
                {data.connectionName}
              </Box>
            </Field>
            <Field label="Primary IP">{primaryIP(data.ipAddresses)}</Field>
            <Field label="Service account">{data.serviceAccountEmailAddress}</Field>
            <Field label="Instance type">{data.instanceType}</Field>
            <Field label="Backend type">{data.backendType}</Field>
            <Field label="Created">{formatDate(data.createTime)}</Field>
          </Box>

          {data.settings && (
            <>
              <Divider sx={{ mb: 2 }} />
              <Typography variant="subtitle1" sx={{ mb: 1 }}>
                Settings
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
                {JSON.stringify(data.settings, null, 2)}
              </Box>
            </>
          )}

          <Divider sx={{ my: 3 }} />
          <GcpTabs
            tabs={TABS}
            value={tab}
            onChange={(next) => setTab(next as TabKey)}
            aria-label="Cloud SQL instance resources"
          />
          {tab === 'databases' && <DatabasesTab instance={instance} />}
          {tab === 'users' && <UsersTab instance={instance} />}
          {tab === 'sslCerts' && <SslCertsTab instance={instance} />}
          {tab === 'operations' && (
            <OperationsTable
              operations={instanceOperations}
              loading={operations.isLoading}
              error={operations.isError ? 'Failed to load operations.' : null}
              emptyMessage="No operations recorded for this instance."
              ariaLabel="Cloud SQL instance operations"
            />
          )}
        </>
      )}

      <InstanceDialog open={editOpen} onClose={() => setEditOpen(false)} instance={data} />

      <Dialog open={deleteOpen} onClose={() => setDeleteOpen(false)} fullWidth maxWidth="xs">
        <DialogTitle>Delete instance</DialogTitle>
        <DialogContent>
          Permanently delete <strong>{instance}</strong> and its databases, users, and client
          certificates?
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
