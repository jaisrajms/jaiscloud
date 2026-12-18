import { useEffect, useMemo, useState } from 'react'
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
  createInstance,
  listTiers,
  patchInstance,
  type CloudSQLInstance,
} from '../../api/gcp/cloudsql'
import { useAccount } from '../../context/AccountContext'

const DATABASE_VERSIONS = [
  'MYSQL_8_0',
  'MYSQL_5_7',
  'POSTGRES_15',
  'POSTGRES_14',
  'SQLSERVER_2019_STANDARD',
  'SQLSERVER_2017_STANDARD',
]

const REGIONS = ['us-central1', 'us-east1', 'us-west1', 'europe-west1', 'asia-east1']
const FALLBACK_TIERS = ['db-f1-micro', 'db-g1-small', 'db-n1-standard-1', 'db-custom-2-7680']

export interface InstanceDialogProps {
  open: boolean
  onClose: () => void
  /** The instance to edit; omitted for a create. */
  instance?: CloudSQLInstance
}

/** Create or edit a Cloud SQL instance's metadata. */
export function InstanceDialog({ open, onClose, instance }: InstanceDialogProps) {
  const { accountId } = useAccount()
  const queryClient = useQueryClient()
  const editing = Boolean(instance)
  const [name, setName] = useState('')
  const [databaseVersion, setDatabaseVersion] = useState('MYSQL_8_0')
  const [region, setRegion] = useState('us-central1')
  const [tier, setTier] = useState('db-f1-micro')
  const [diskSize, setDiskSize] = useState('10')
  const [availability, setAvailability] = useState('ZONAL')
  const [rootPassword, setRootPassword] = useState('')

  const tiers = useQuery({
    queryKey: ['gcp', 'cloudsql', 'tiers', accountId],
    queryFn: listTiers,
    enabled: open,
    staleTime: 60_000,
  })

  const tierOptions = useMemo(() => {
    const names = tiers.data?.tiers.map((entry) => entry.tier) ?? []
    const options = [...new Set([tier || 'db-f1-micro', ...names])]
    return options.length > 1 ? options : FALLBACK_TIERS
  }, [tiers.data, tier])

  useEffect(() => {
    if (!open) return
    setName(instance?.name ?? '')
    setDatabaseVersion(instance?.databaseVersion ?? 'MYSQL_8_0')
    setRegion(instance?.region ?? 'us-central1')
    setTier(instance?.tier ?? 'db-f1-micro')
    setDiskSize(instance?.dataDiskSizeGb ?? '10')
    setAvailability(instance?.availabilityType ?? 'ZONAL')
    setRootPassword('')
  }, [open, instance])

  const save = useMutation({
    mutationFn: () => {
      const settings = {
        tier: tier.trim() || 'db-f1-micro',
        dataDiskSizeGb: diskSize.trim() || '10',
        availabilityType: availability,
      }
      if (editing && instance) {
        return patchInstance(instance.name, { settings })
      }
      return createInstance({
        name: name.trim(),
        region: region.trim() || 'us-central1',
        databaseVersion,
        rootPassword: rootPassword || undefined,
        settings,
      })
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['gcp', 'cloudsql'] })
      onClose()
    },
  })

  const canSave = Boolean(editing || name.trim()) && Boolean(region.trim()) && !save.isPending

  return (
    <Dialog open={open} onClose={onClose} fullWidth maxWidth="sm">
      <DialogTitle>{editing ? `Edit ${instance?.name}` : 'Create instance'}</DialogTitle>
      <DialogContent>
        <Stack spacing={2} sx={{ mt: 1 }}>
          {save.isError && (
            <Alert severity="error">
              Could not {editing ? 'update' : 'create'} the instance:{' '}
              {(save.error as Error).message}
            </Alert>
          )}
          <TextField
            autoFocus={!editing}
            label="Instance ID"
            value={name}
            onChange={(event) => setName(event.target.value)}
            disabled={editing}
            placeholder="my-database"
            helperText={editing ? 'The instance ID is immutable.' : 'Lowercase letters, numbers, and hyphens.'}
            fullWidth
          />
          <Stack direction={{ xs: 'column', sm: 'row' }} spacing={2}>
            <TextField
              select
              label="Database version"
              value={databaseVersion}
              onChange={(event) => setDatabaseVersion(event.target.value)}
              disabled={editing}
              fullWidth
            >
              {DATABASE_VERSIONS.map((version) => (
                <MenuItem key={version} value={version}>
                  {version}
                </MenuItem>
              ))}
            </TextField>
            <TextField
              select
              label="Region"
              value={region}
              onChange={(event) => setRegion(event.target.value)}
              disabled={editing}
              fullWidth
            >
              {REGIONS.map((value) => (
                <MenuItem key={value} value={value}>
                  {value}
                </MenuItem>
              ))}
            </TextField>
          </Stack>
          <Stack direction={{ xs: 'column', sm: 'row' }} spacing={2}>
            <TextField
              select
              label="Machine tier"
              value={tier}
              onChange={(event) => setTier(event.target.value)}
              fullWidth
            >
              {tierOptions.map((value) => (
                <MenuItem key={value} value={value}>
                  {value}
                </MenuItem>
              ))}
            </TextField>
            <TextField
              label="Storage (GB)"
              value={diskSize}
              onChange={(event) => setDiskSize(event.target.value)}
              slotProps={{ htmlInput: { inputMode: 'numeric' } }}
              fullWidth
            />
          </Stack>
          <TextField
            select
            label="Availability"
            value={availability}
            onChange={(event) => setAvailability(event.target.value)}
            fullWidth
          >
            <MenuItem value="ZONAL">Single zone (ZONAL)</MenuItem>
            <MenuItem value="REGIONAL">High availability (REGIONAL)</MenuItem>
          </TextField>
          {!editing && (
            <TextField
              type="password"
              label="Root password (optional)"
              value={rootPassword}
              onChange={(event) => setRootPassword(event.target.value)}
              helperText="Metadata-only emulator: the password is accepted but never stored or applied."
              fullWidth
            />
          )}
          <Alert severity="info" variant="outlined">
            Cloud SQL is metadata-only here: no database server is started and no IP accepts
            connections.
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
