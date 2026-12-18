import { Chip, Typography } from '@mui/material'
import type { CloudSQLOperation } from '../../api/gcp/cloudsql'
import { formatDate } from '../../lib/date'
import { statusColor } from './util'
import { GcpDataTable, type GcpColumn } from '../common/GcpDataTable'

const OPERATION_COLUMNS: GcpColumn<CloudSQLOperation>[] = [
  {
    key: 'operationType',
    header: 'Operation type',
    sortable: true,
    sortValue: (operation) => operation.operationType ?? '',
    render: (operation) => operation.operationType || '—',
  },
  {
    key: 'status',
    header: 'Status',
    sortable: true,
    sortValue: (operation) => operation.status ?? '',
    render: (operation) => (
      <Chip size="small" label={operation.status || 'UNKNOWN'} color={statusColor(operation.status)} />
    ),
  },
  {
    key: 'targetId',
    header: 'Target',
    sortable: true,
    sortValue: (operation) => operation.targetId ?? '',
    render: (operation) => operation.targetId || '—',
  },
  {
    key: 'targetProject',
    header: 'Project',
    sortable: true,
    sortValue: (operation) => operation.targetProject ?? '',
    render: (operation) => operation.targetProject || '—',
  },
  {
    key: 'user',
    header: 'User',
    sortable: true,
    sortValue: (operation) => operation.user ?? '',
    render: (operation) => operation.user || '—',
  },
  {
    key: 'insertTime',
    header: 'Started',
    sortable: true,
    sortValue: (operation) => operation.insertTime ?? null,
    render: (operation) => formatDate(operation.insertTime),
  },
  {
    key: 'name',
    header: 'Operation ID',
    sortable: true,
    sortValue: (operation) => operation.name ?? '',
    render: (operation) => (
      <Typography variant="body2" sx={{ fontFamily: 'monospace', overflowWrap: 'anywhere' }}>
        {operation.name || '—'}
      </Typography>
    ),
  },
]

export interface OperationsTableProps {
  operations: CloudSQLOperation[]
  loading?: boolean
  error?: string | null
  emptyMessage?: string
  ariaLabel?: string
}

/** Read-only Cloud SQL operations table shared by the global and per-instance views. */
export function OperationsTable({
  operations,
  loading = false,
  error = null,
  emptyMessage = 'No operations recorded in this project.',
  ariaLabel = 'Cloud SQL operations',
}: OperationsTableProps) {
  return (
    <GcpDataTable
      aria-label={ariaLabel}
      columns={OPERATION_COLUMNS}
      rows={operations}
      getRowKey={(operation) => operation.name || `${operation.operationType}-${operation.insertTime}`}
      loading={loading}
      error={error}
      emptyMessage={emptyMessage}
    />
  )
}
