/** MUI Chip color for a Cloud SQL instance or operation status. */
export function statusColor(
  status?: string,
): 'success' | 'warning' | 'error' | 'default' {
  switch ((status || '').toUpperCase()) {
    case 'RUNNABLE':
    case 'DONE':
      return 'success'
    case 'PENDING_CREATE':
    case 'MAINTENANCE':
    case 'SUSPENDED':
    case 'PENDING':
      return 'warning'
    case 'FAILED':
      return 'error'
    default:
      return 'default'
  }
}

/** First PRIMARY IP address of an instance, or an em dash. */
export function primaryIP(addresses?: { type?: string; ipAddress?: string }[]): string {
  const primary = addresses?.find((ip) => (ip.type || '').toUpperCase() === 'PRIMARY')
  return primary?.ipAddress || addresses?.[0]?.ipAddress || '—'
}

/** Render an opaque Cloud SQL settings map fields defensively as text. */
export function text(value: unknown): string {
  if (value === null || value === undefined) return ''
  return typeof value === 'string' ? value : String(value)
}
