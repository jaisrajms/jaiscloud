import { describe, expect, it } from 'vitest'
import { primaryIP, statusColor, text } from './util'

describe('cloudsql util', () => {
  it('maps RUNNABLE and DONE to success', () => {
    expect(statusColor('RUNNABLE')).toBe('success')
    expect(statusColor('DONE')).toBe('success')
    expect(statusColor('MAINTENANCE')).toBe('warning')
    expect(statusColor('FAILED')).toBe('error')
    expect(statusColor(undefined)).toBe('default')
  })

  it('picks the PRIMARY IP and falls back to the first address', () => {
    expect(
      primaryIP([
        { type: 'PRIVATE', ipAddress: '10.0.0.2' },
        { type: 'PRIMARY', ipAddress: '34.1.2.3' },
      ]),
    ).toBe('34.1.2.3')
    expect(primaryIP([{ type: 'PRIMARY', ipAddress: '35.1.1.1' }])).toBe('35.1.1.1')
    expect(primaryIP([])).toBe('—')
  })

  it('renders scalar text defensively', () => {
    expect(text(10)).toBe('10')
    expect(text(undefined)).toBe('')
  })
})
