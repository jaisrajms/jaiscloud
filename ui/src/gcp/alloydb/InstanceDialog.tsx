import { useEffect, useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import {
  Alert,
  Button,
  Checkbox,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  FormControlLabel,
  MenuItem,
  Stack,
  TextField,
} from '@mui/material'
import {
  createInstance,
  updateInstance,
  type AlloyDBInstance,
} from '../../api/gcp/alloydb'
import { useAccount } from '../../context/AccountContext'

const INSTANCE_TYPES = ['PRIMARY', 'READ_POOL', 'SECONDARY']
const AVAILABILITY_TYPES = ['REGIONAL', 'ZONAL']
const ACTIVATION_POLICIES = ['ALWAYS', 'NEVER']

export interface InstanceDialogProps {
  open: boolean
  onClose: () => void
  location: string
  cluster: string
  /** The instance to edit; omitted for a create. */
  instance?: AlloyDBInstance
}

/** Create or edit an AlloyDB instance inside a cluster. */
export function InstanceDialog({
  open,
  onClose,
  location,
  cluster,
  instance,
}: InstanceDialogProps) {
  const { accountId } = useAccount()
  const queryClient = useQueryClient()
  const editing = Boolean(instance)
  const [instanceId, setInstanceId] = useState('')
  const [displayName, setDisplayName] = useState('')
  const [instanceType, setInstanceType] = useState('PRIMARY')
  const [cpuCount, setCpuCount] = useState('2')
  const [availabilityType, setAvailabilityType] = useState('REGIONAL')
  const [activationPolicy, setActivationPolicy] = useState('ALWAYS')
  const [enablePublicIp, setEnablePublicIp] = useState(false)
  const [nodeCount, setNodeCount] = useState('1')

  useEffect(() => {
    if (!open) return
    setInstanceId(instance?.instanceId ?? '')
    setDisplayName(instance?.displayName ?? '')
    setInstanceType(instance?.instanceType ?? 'PRIMARY')
    const cpu = instance?.machineConfig?.cpuCount
    setCpuCount(cpu === null || cpu === undefined ? '2' : String(cpu))
    setAvailabilityType(instance?.availabilityType ?? 'REGIONAL')
    setActivationPolicy(instance?.activationPolicy ?? 'ALWAYS')
    setEnablePublicIp(Boolean(instance?.networkConfig?.enablePublicIp))
    const nodes = instance?.readPoolConfig?.nodeCount
    setNodeCount(nodes === null || nodes === undefined ? '1' : String(nodes))
  }, [open, instance])

  const save = useMutation({
    mutationFn: () => {
      const cpu = Number.parseInt(cpuCount, 10)
      const nodes = Number.parseInt(nodeCount, 10)
      const machineConfig = Number.isFinite(cpu) && cpu > 0 ? { cpuCount: cpu } : undefined
      const networkConfig = { enablePublicIp }
      const readPoolConfig =
        (editing ? instanceType : instanceType) === 'READ_POOL' && Number.isFinite(nodes) && nodes > 0
          ? { nodeCount: nodes }
          : undefined
      if (editing && instance) {
        const mask = ['displayName', 'availabilityType', 'activationPolicy', 'machineConfig', 'networkConfig']
        if (readPoolConfig) mask.push('readPoolConfig')
        return updateInstance(location, cluster, instance.instanceId ?? '', {
          displayName: displayName.trim(),
          availabilityType,
          activationPolicy,
          machineConfig,
          networkConfig,
          readPoolConfig,
          updateMask: mask.join(','),
        })
      }
      return createInstance(location, cluster, {
        instanceId: instanceId.trim(),
        displayName: displayName.trim() || undefined,
        instanceType,
        availabilityType,
        activationPolicy,
        machineConfig,
        networkConfig,
        readPoolConfig,
      })
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['gcp', 'alloydb'] })
      onClose()
    },
  })

  const canSave = Boolean(editing || instanceId.trim()) && !save.isPending

  return (
    <Dialog open={open} onClose={onClose} fullWidth maxWidth="sm">
      <DialogTitle>
        {editing ? `Edit ${instance?.instanceId ?? 'instance'}` : 'Create instance'}
      </DialogTitle>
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
            value={instanceId}
            onChange={(event) => setInstanceId(event.target.value)}
            disabled={editing}
            placeholder="primary"
            helperText={
              editing ? 'The instance ID is immutable.' : 'Lowercase letters, numbers, and hyphens.'
            }
            fullWidth
          />
          <TextField
            label="Display name"
            value={displayName}
            onChange={(event) => setDisplayName(event.target.value)}
            fullWidth
          />
          <Stack direction={{ xs: 'column', sm: 'row' }} spacing={2}>
            <TextField
              select
              label="Instance type"
              value={instanceType}
              onChange={(event) => setInstanceType(event.target.value)}
              disabled={editing}
              fullWidth
            >
              {INSTANCE_TYPES.map((value) => (
                <MenuItem key={value} value={value}>
                  {value}
                </MenuItem>
              ))}
            </TextField>
            <TextField
              label="CPU count"
              value={cpuCount}
              onChange={(event) => setCpuCount(event.target.value)}
              slotProps={{ htmlInput: { inputMode: 'numeric' } }}
              fullWidth
            />
          </Stack>
          <Stack direction={{ xs: 'column', sm: 'row' }} spacing={2}>
            <TextField
              select
              label="Availability"
              value={availabilityType}
              onChange={(event) => setAvailabilityType(event.target.value)}
              fullWidth
            >
              {AVAILABILITY_TYPES.map((value) => (
                <MenuItem key={value} value={value}>
                  {value}
                </MenuItem>
              ))}
            </TextField>
            <TextField
              select
              label="Activation policy"
              value={activationPolicy}
              onChange={(event) => setActivationPolicy(event.target.value)}
              fullWidth
            >
              {ACTIVATION_POLICIES.map((value) => (
                <MenuItem key={value} value={value}>
                  {value}
                </MenuItem>
              ))}
            </TextField>
          </Stack>
          {instanceType === 'READ_POOL' && (
            <TextField
              label="Read pool nodes"
              value={nodeCount}
              onChange={(event) => setNodeCount(event.target.value)}
              slotProps={{ htmlInput: { inputMode: 'numeric' } }}
              fullWidth
            />
          )}
          <FormControlLabel
            control={
              <Checkbox
                checked={enablePublicIp}
                onChange={(event) => setEnablePublicIp(event.target.checked)}
              />
            }
            label="Enable public IP"
          />
          <Alert severity="info" variant="outlined">
            Metadata-only emulator: the synthesized IP is cosmetic and nothing listens on it.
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
