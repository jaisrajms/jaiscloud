import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Stack } from '@mui/material'
import { listOperations } from '../../api/gcp/cloudsql'
import { useAccount } from '../../context/AccountContext'
import { OperationsTable } from './OperationsTable'
import { GcpPageHeader } from '../common/GcpPageHeader'
import { GcpToolbar } from '../common/GcpToolbar'
import { filterRows } from '../common/pagination'

/** Read-only Cloud SQL operations for the project. */
export function OperationsPage() {
  const { accountId } = useAccount()
  const [filter, setFilter] = useState('')
  const operations = useQuery({
    queryKey: ['gcp', 'cloudsql', 'operations', accountId],
    queryFn: listOperations,
  })
  const rows = filterRows(operations.data?.operations ?? [], filter, (operation) =>
    [
      operation.operationType ?? '',
      operation.status ?? '',
      operation.targetId ?? '',
      operation.name ?? '',
    ].join(' '),
  )

  return (
    <Stack>
      <GcpPageHeader
        id="cloudsql"
        title="Cloud SQL"
        subtitle={`Operations · project ${accountId || '—'}`}
      />
      <GcpToolbar
        filter={filter}
        onFilterChange={setFilter}
        filterPlaceholder="Filter operations"
        onRefresh={() => void operations.refetch()}
        refreshing={operations.isFetching}
      />
      <OperationsTable
        operations={rows}
        loading={operations.isLoading}
        error={operations.isError ? 'Failed to load operations.' : null}
        emptyMessage={filter ? 'No operations match the filter.' : 'No operations recorded in this project.'}
      />
    </Stack>
  )
}
