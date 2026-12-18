import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  Alert,
  Box,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  IconButton,
  Stack,
  TextField,
  Tooltip,
  Typography,
} from '@mui/material'
import AddIcon from '@mui/icons-material/Add'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutlined'
import {
  createSslCert,
  deleteSslCert,
  listSslCerts,
  type SslCert,
  type SslCertInsertResponse,
} from '../../api/gcp/cloudsql'
import { useAccount } from '../../context/AccountContext'
import { formatDate } from '../../lib/date'
import { GcpDataTable, type GcpColumn } from '../common/GcpDataTable'

function CopyRow({ label, value }: { label: string; value: string }) {
  const [copied, setCopied] = useState(false)
  const copy = () => {
    void navigator.clipboard?.writeText(value).then(() => setCopied(true)).catch(() => undefined)
  }
  return (
    <Stack spacing={0.5}>
      <Stack direction="row" sx={{ alignItems: 'center', justifyContent: 'space-between' }}>
        <Typography variant="caption" color="text.secondary">
          {label}
        </Typography>
        <Button size="small" onClick={copy}>
          {copied ? 'Copied' : 'Copy'}
        </Button>
      </Stack>
      <Box
        component="pre"
        sx={{
          m: 0,
          p: 1.5,
          maxHeight: 180,
          overflow: 'auto',
          borderRadius: 1,
          border: '1px solid',
          borderColor: 'divider',
          bgcolor: 'action.hover',
          fontSize: 12,
        }}
      >
        {value}
      </Box>
    </Stack>
  )
}

export function SslCertsTab({ instance }: { instance: string }) {
  const { accountId } = useAccount()
  const queryClient = useQueryClient()
  const [createOpen, setCreateOpen] = useState(false)
  const [commonName, setCommonName] = useState('')
  const [created, setCreated] = useState<SslCertInsertResponse | null>(null)

  const certs = useQuery({
    queryKey: ['gcp', 'cloudsql', 'sslCerts', instance, accountId],
    queryFn: () => listSslCerts(instance),
    enabled: Boolean(instance),
  })
  const invalidate = () => void queryClient.invalidateQueries({ queryKey: ['gcp', 'cloudsql'] })

  const create = useMutation({
    mutationFn: () => createSslCert(instance, commonName.trim()),
    onSuccess: (response) => {
      invalidate()
      setCreateOpen(false)
      setCommonName('')
      setCreated(response)
    },
  })
  const remove = useMutation({
    mutationFn: (cert: SslCert) => deleteSslCert(instance, cert.sha1Fingerprint || ''),
    onSuccess: invalidate,
  })

  const columns: GcpColumn<SslCert>[] = [
    {
      key: 'commonName',
      header: 'Common name',
      sortable: true,
      sortValue: (cert) => cert.commonName ?? '',
      render: (cert) => cert.commonName || '—',
    },
    {
      key: 'sha1Fingerprint',
      header: 'SHA-1 fingerprint',
      sortable: true,
      sortValue: (cert) => cert.sha1Fingerprint ?? '',
      render: (cert) => (
        <Typography variant="body2" sx={{ fontFamily: 'monospace', overflowWrap: 'anywhere' }}>
          {cert.sha1Fingerprint || '—'}
        </Typography>
      ),
    },
    {
      key: 'createTime',
      header: 'Created',
      sortable: true,
      sortValue: (cert) => cert.createTime ?? null,
      render: (cert) => formatDate(cert.createTime),
    },
    {
      key: 'expirationTime',
      header: 'Expires',
      sortable: true,
      sortValue: (cert) => cert.expirationTime ?? null,
      render: (cert) => formatDate(cert.expirationTime),
    },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (cert) => (
        <Tooltip title="Delete certificate">
          <span>
            <IconButton
              size="small"
              disabled={remove.isPending}
              onClick={() => remove.mutate(cert)}
              aria-label={`Delete ${cert.commonName}`}
            >
              <DeleteOutlineIcon fontSize="small" />
            </IconButton>
          </span>
        </Tooltip>
      ),
    },
  ]

  return (
    <Stack>
      <Stack direction="row" spacing={1} sx={{ alignItems: 'center', mb: 1.5, flexWrap: 'wrap' }}>
        <Typography variant="body2" color="text.secondary" sx={{ flexGrow: 1 }}>
          Client certificates are self-signed and there is no TLS endpoint to chain them to.
        </Typography>
        <Button variant="contained" size="small" startIcon={<AddIcon />} onClick={() => setCreateOpen(true)}>
          Create client certificate
        </Button>
      </Stack>
      {remove.isError && (
        <Alert severity="error" sx={{ mb: 2 }}>
          Delete failed.
        </Alert>
      )}
      <GcpDataTable
        aria-label="Cloud SQL client certificates"
        columns={columns}
        rows={certs.data?.certs ?? []}
        getRowKey={(cert) => cert.sha1Fingerprint || cert.commonName || ''}
        loading={certs.isLoading}
        error={certs.isError ? 'Failed to load certificates.' : null}
        emptyMessage="No client certificates on this instance."
      />

      <Dialog open={createOpen} onClose={() => setCreateOpen(false)} fullWidth maxWidth="xs">
        <DialogTitle>Create client certificate</DialogTitle>
        <DialogContent>
          <Stack spacing={2} sx={{ mt: 1 }}>
            {create.isError && (
              <Alert severity="error">
                Could not create the certificate: {(create.error as Error).message}
              </Alert>
            )}
            <TextField
              autoFocus
              label="Common name"
              value={commonName}
              onChange={(event) => setCommonName(event.target.value)}
              helperText="Letters, dots, hyphens, underscores, and spaces only (no digits)."
              fullWidth
            />
          </Stack>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setCreateOpen(false)}>Cancel</Button>
          <Button
            variant="contained"
            disabled={!commonName.trim() || create.isPending}
            onClick={() => create.mutate()}
          >
            Create
          </Button>
        </DialogActions>
      </Dialog>

      <Dialog open={created != null} onClose={() => setCreated(null)} fullWidth maxWidth="md">
        <DialogTitle>Client certificate created</DialogTitle>
        <DialogContent>
          <Stack spacing={2} sx={{ mt: 1 }}>
            <Alert severity="warning">
              Copy the private key now. It is shown only once and cannot be retrieved again.
            </Alert>
            {created && (
              <>
                <Typography variant="body2">
                  Common name: <strong>{created.clientCert.certInfo.commonName}</strong> ·
                  Fingerprint: <code>{created.clientCert.certInfo.sha1Fingerprint}</code>
                </Typography>
                <CopyRow label="Private key (PEM)" value={created.clientCert.certPrivateKey} />
                <CopyRow label="Client certificate (PEM)" value={created.clientCert.certInfo.cert || ''} />
              </>
            )}
          </Stack>
        </DialogContent>
        <DialogActions>
          <Button variant="contained" onClick={() => setCreated(null)}>
            Done
          </Button>
        </DialogActions>
      </Dialog>
    </Stack>
  )
}
