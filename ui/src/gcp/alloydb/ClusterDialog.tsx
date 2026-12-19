import { useEffect, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  Alert,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  MenuItem,
  Stack,
  TextField,
} from '@mui/material'
import {
  createCluster,
  getDataPlane,
  listLocations,
  updateCluster,
  type AlloyDBCluster,
} from '../../api/gcp/alloydb'
import { useAccount } from '../../context/AccountContext'
import { formatLabels, parseLabels } from './util'

const DATABASE_VERSIONS = ['POSTGRES_15', 'POSTGRES_16', 'POSTGRES_17', 'POSTGRES_18']
const FALLBACK_LOCATIONS = [
  'asia-east1',
  'asia-northeast1',
  'asia-southeast1',
  'europe-north1',
  'europe-west1',
  'europe-west4',
  'us-central1',
  'us-east1',
  'us-east4',
  'us-west1',
]

export interface ClusterDialogProps {
  open: boolean
  onClose: () => void
  /** The cluster to edit; omitted for a create. */
  cluster?: AlloyDBCluster
}

/** Create or edit an AlloyDB cluster's metadata. */
export function ClusterDialog({ open, onClose, cluster }: ClusterDialogProps) {
  const { accountId } = useAccount()
  const queryClient = useQueryClient()
  const editing = Boolean(cluster)
  const [clusterId, setClusterId] = useState('')
  const [location, setLocation] = useState('us-central1')
  const [displayName, setDisplayName] = useState('')
  const [clusterType, setClusterType] = useState('PRIMARY')
  const [databaseVersion, setDatabaseVersion] = useState('POSTGRES_18')
  const [network, setNetwork] = useState('')
  const [labelsText, setLabelsText] = useState('')
  const [initialUser, setInitialUser] = useState('')
  const [initialPassword, setInitialPassword] = useState('')

  const locations = useQuery({
    queryKey: ['gcp', 'alloydb', 'locations', accountId],
    queryFn: listLocations,
    enabled: open,
    staleTime: 60_000,
  })

  const dataPlane = useQuery({
    queryKey: ['gcp', 'alloydb', 'dataplane', accountId],
    queryFn: getDataPlane,
    enabled: open,
    staleTime: 60_000,
  })
  const sharedMode = dataPlane.data?.mode === 'shared'

  const locationOptions = locations.data?.locations.map((entry) => entry.locationId) ?? []
  const options = locationOptions.length > 0 ? locationOptions : FALLBACK_LOCATIONS

  useEffect(() => {
    if (!open) return
    setClusterId(cluster?.clusterId ?? '')
    setLocation(cluster?.location ?? 'us-central1')
    setDisplayName(cluster?.displayName ?? '')
    setClusterType(cluster?.clusterType ?? 'PRIMARY')
    setDatabaseVersion(cluster?.databaseVersion ?? 'POSTGRES_18')
    setNetwork(
      typeof cluster?.networkConfig?.network === 'string' ? cluster.networkConfig.network : '',
    )
    setLabelsText(formatLabels(cluster?.labels))
    setInitialUser('')
    setInitialPassword('')
  }, [open, cluster])

  useEffect(() => {
    if (open && !cluster && sharedMode && dataPlane.data?.postgresVersion) {
      setDatabaseVersion(`POSTGRES_${dataPlane.data.postgresVersion}`)
    }
  }, [open, cluster, sharedMode, dataPlane.data?.postgresVersion])

  const save = useMutation({
    mutationFn: () => {
      if (editing && cluster?.location && cluster.clusterId) {
        return updateCluster(cluster.location, cluster.clusterId, {
          displayName: displayName.trim(),
          labels: parseLabels(labelsText),
          updateMask: 'displayName,labels',
        })
      }
      return createCluster({
        clusterId: clusterId.trim(),
        location,
        displayName: displayName.trim() || undefined,
        clusterType,
        databaseVersion,
        network: network.trim() || undefined,
        labels: labelsText.trim() ? parseLabels(labelsText) : undefined,
        initialUser:
          initialUser.trim() || initialPassword
            ? { user: initialUser.trim() || undefined, password: initialPassword || undefined }
            : undefined,
      })
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['gcp', 'alloydb'] })
      onClose()
    },
  })

  const canSave = Boolean(editing || (clusterId.trim() && location.trim())) && !save.isPending

  return (
    <Dialog open={open} onClose={onClose} fullWidth maxWidth="sm">
      <DialogTitle>
        {editing ? `Edit ${cluster?.clusterId ?? 'cluster'}` : 'Create cluster'}
      </DialogTitle>
      <DialogContent>
        <Stack spacing={2} sx={{ mt: 1 }}>
          {save.isError && (
            <Alert severity="error">
              Could not {editing ? 'update' : 'create'} the cluster:{' '}
              {(save.error as Error).message}
            </Alert>
          )}
          <TextField
            autoFocus={!editing}
            label="Cluster ID"
            value={clusterId}
            onChange={(event) => setClusterId(event.target.value)}
            disabled={editing}
            placeholder="my-cluster"
            helperText={
              editing ? 'The cluster ID is immutable.' : 'Lowercase letters, numbers, and hyphens.'
            }
            fullWidth
          />
          <Stack direction={{ xs: 'column', sm: 'row' }} spacing={2}>
            <TextField
              select
              label="Region"
              value={location}
              onChange={(event) => setLocation(event.target.value)}
              disabled={editing}
              fullWidth
            >
              {options.map((value) => (
                <MenuItem key={value} value={value}>
                  {value}
                </MenuItem>
              ))}
            </TextField>
            <TextField
              select
              label="Cluster type"
              value={clusterType}
              onChange={(event) => setClusterType(event.target.value)}
              disabled={editing}
              fullWidth
            >
              <MenuItem value="PRIMARY">Primary</MenuItem>
              <MenuItem value="SECONDARY">Secondary</MenuItem>
            </TextField>
          </Stack>
          <Stack direction={{ xs: 'column', sm: 'row' }} spacing={2}>
            <TextField
              select
              label="Database version"
              value={databaseVersion}
              onChange={(event) => setDatabaseVersion(event.target.value)}
              disabled={editing || sharedMode}
              fullWidth
            >
              {DATABASE_VERSIONS.map((version) => (
                <MenuItem key={version} value={version}>
                  {version}
                </MenuItem>
              ))}
            </TextField>
            <TextField
              label="Display name"
              value={displayName}
              onChange={(event) => setDisplayName(event.target.value)}
              placeholder="Production"
              fullWidth
            />
          </Stack>
          <TextField
            label="Labels"
            value={labelsText}
            onChange={(event) => setLabelsText(event.target.value)}
            placeholder="env=prod, tier=critical"
            helperText="Comma-separated key=value pairs."
            fullWidth
          />
          {!editing && (
            <>
              <TextField
                label="Network (optional)"
                value={network}
                onChange={(event) => setNetwork(event.target.value)}
                placeholder="projects/my-project/global/networks/default"
                fullWidth
              />
              <Stack direction={{ xs: 'column', sm: 'row' }} spacing={2}>
                <TextField
                  label="Initial user (optional)"
                  value={initialUser}
                  onChange={(event) => setInitialUser(event.target.value)}
                  placeholder="postgres"
                  fullWidth
                />
                <TextField
                  type="password"
                  label="Initial password (optional)"
                  value={initialPassword}
                  onChange={(event) => setInitialPassword(event.target.value)}
                  helperText="Accepted but never stored or echoed."
                  fullWidth
                />
              </Stack>
            </>
          )}
          <Alert severity="info" variant="outlined">
            {sharedMode
              ? `Shared SQL data plane: one ${dataPlane.data?.runtime ?? 'managed'} PostgreSQL ${dataPlane.data?.postgresVersion ?? ''} server (${dataPlane.data?.connectionHost ?? dataPlane.data?.host ?? ''}:${dataPlane.data?.connectionPort ?? dataPlane.data?.port ?? ''}) serves every cluster in this deployment; clusters share the server and fixed admin login postgres/postgres.`
              : 'In metadata-only mode no PostgreSQL server is started and no IP accepts connections.'}
          </Alert>
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>Cancel</Button>
        <Button variant="contained" disabled={!canSave} onClick={() => save.mutate()}>
          {editing ? 'Save' : 'Create'}
        </Button>
      </DialogActions>
    </Dialog>
  )
}
