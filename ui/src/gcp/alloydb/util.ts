import type { AlloyDBInstance, AlloyDBOperation } from '../../api/gcp/alloydb'

/** MUI Chip color for an AlloyDB cluster/instance state or operation status. */
export function statusColor(
  status?: string,
): 'success' | 'warning' | 'error' | 'default' {
  switch ((status || '').toUpperCase()) {
    case 'READY':
    case 'DONE':
      return 'success'
    case 'CREATING':
    case 'UPDATING':
    case 'DELETING':
    case 'MAINTENANCE':
    case 'RUNNING':
    case 'PENDING':
      return 'warning'
    case 'FAILED':
    case 'ERROR':
      return 'error'
    default:
      return 'default'
  }
}

/** First private IP address of an instance, or an em dash. */
export function instanceIP(instance: AlloyDBInstance): string {
  return instance.ipAddress || '—'
}

/** Render an opaque map field defensively as text. */
export function text(value: unknown): string {
  if (value === null || value === undefined) return ''
  return typeof value === 'string' ? value : String(value)
}

/** Format a labels/annotations map as `key=value, key2=value2`. */
export function formatLabels(labels?: Record<string, string>): string {
  if (!labels) return ''
  return Object.keys(labels)
    .sort()
    .map((key) => `${key}=${labels[key]}`)
    .join(', ')
}

/** Parse `key=value, key2=value2` into a map; malformed entries are skipped. */
export function parseLabels(input: string): Record<string, string> {
  const out: Record<string, string> = {}
  for (const part of input.split(',')) {
    const trimmed = part.trim()
    if (!trimmed) continue
    const eq = trimmed.indexOf('=')
    if (eq <= 0) continue
    const key = trimmed.slice(0, eq).trim()
    const value = trimmed.slice(eq + 1).trim()
    if (key) out[key] = value
  }
  return out
}

/** Whether an operation belongs to the given cluster (its own resource or a child). */
export function belongsToCluster(
  operation: AlloyDBOperation,
  location: string,
  cluster: string,
): boolean {
  if (operation.location && operation.location !== location) return false
  const clusterPath = `/clusters/${cluster}`
  return Boolean(operation.target && (operation.target.endsWith(clusterPath) || operation.target.includes(`${clusterPath}/`)))
}

/** CPU count from a machineConfig map, or an em dash. */
export function cpuCount(instance: AlloyDBInstance): string {
  const raw = instance.machineConfig?.cpuCount
  if (raw === null || raw === undefined) return '—'
  return String(raw)
}
