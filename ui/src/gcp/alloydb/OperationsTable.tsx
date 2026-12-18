import { Chip, Typography } from '@mui/material'
import type { AlloyDBOperation } from '../../api/gcp/alloydb'
import { formatDate } from '../../lib/date'
import { statusColor } from './util'
import { GcpDataTable, type GcpColumn } from '../common/GcpDataTable'

const OPERATION_COLUMNS: GcpColumn<AlloyDBOperation>[] = [
  {
    key: 'verb',
    header: 'Verb',
    sortable: true,
    sortValue: (operation) => operation.verb ?? '',
    render: (operation) => operation.verb || '—',
  },
  {
    key: 'status',
    header: 'Status',
    sortable: true,
    sortValue: (operation) => (operation.done ? 'DONE' : 'RUNNING'),
    render: (operation) => (
      <Chip
        size="small"
        label={operation.done ? 'DONE' : 'RUNNING'}
        color={statusColor(operation.done ? 'DONE' : 'RUNNING')}
      />
    ),
  },
  {
    key: 'target',
    header: 'Target',
    sortable: true,
    sortValue: (operation) => operation.target ?? '',
    render: (operation) => (
      <Typography variant="body2" sx={{ fontFamily: 'monospace', overflowWrap: 'anywhere' }}>
        {operation.target || '—'}
      </Typography>
    ),
  },
  {
    key: 'location',
    header: 'Region',
    sortable: true,
    sortValue: (operation) => operation.location ?? '',
    render: (operation) => operation.location || '—',
  },
  {
    key: 'createTime',
    header: 'Started',
    sortable: true,
    sortValue: (operation) => operation.createTime ?? null,
    render: (operation) => formatDate(operation.createTime),
  },
  {
    key: 'endTime',
    header: 'Ended',
    sortable: true,
    sortValue: (operation) => operation.endTime ?? null,
    render: (operation) => formatDate(operation.endTime),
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
  operations: AlloyDBOperation[]
  loading?: boolean
  error?: string | null
  emptyMessage?: string
  ariaLabel?: string
}

/** Read-only AlloyDB operations table shared by the global and per-cluster views. */
export function OperationsTable({
  operations,
  loading = false,
  error = null,
  emptyMessage = 'No operations recorded in this project.',
  ariaLabel = 'AlloyDB operations',
}: OperationsTableProps) {
  return (
    <GcpDataTable
      aria-label={ariaLabel}
      columns={OPERATION_COLUMNS}
      rows={operations}
      getRowKey={(operation) => operation.name || `${operation.verb}-${operation.createTime}`}
      loading={loading}
      error={error}
      emptyMessage={emptyMessage}
    />
  )
}
