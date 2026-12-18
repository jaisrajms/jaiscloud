import { describe, expect, it } from 'vitest'
import {
  belongsToCluster,
  cpuCount,
  formatLabels,
  instanceIP,
  parseLabels,
  statusColor,
  text,
} from './util'

describe('alloydb util', () => {
  it('maps READY and DONE to success', () => {
    expect(statusColor('READY')).toBe('success')
    expect(statusColor('DONE')).toBe('success')
    expect(statusColor('RUNNING')).toBe('warning')
    expect(statusColor('FAILED')).toBe('error')
    expect(statusColor(undefined)).toBe('default')
  })

  it('renders the instance IP or an em dash', () => {
    expect(instanceIP({ name: 'i', ipAddress: '10.0.0.5' })).toBe('10.0.0.5')
    expect(instanceIP({ name: 'i' })).toBe('—')
  })

  it('parses and formats labels', () => {
    expect(parseLabels('env=prod, tier=critical')).toEqual({ env: 'prod', tier: 'critical' })
    expect(parseLabels('bad, =x, k=')).toEqual({ k: '' })
    expect(formatLabels({ b: '2', a: '1' })).toBe('a=1, b=2')
    expect(formatLabels(undefined)).toBe('')
  })

  it('filters operations by cluster target and location', () => {
    const clusterTarget = 'projects/p/locations/us-central1/clusters/c'
    expect(belongsToCluster({ name: 'op', done: true, target: clusterTarget, location: 'us-central1' }, 'us-central1', 'c')).toBe(true)
    expect(
      belongsToCluster(
        { name: 'op', done: true, target: `${clusterTarget}/instances/i`, location: 'us-central1' },
        'us-central1',
        'c',
      ),
    ).toBe(true)
    expect(belongsToCluster({ name: 'op', done: true, target: clusterTarget, location: 'europe-west1' }, 'us-central1', 'c')).toBe(false)
    expect(belongsToCluster({ name: 'op', done: true, target: 'projects/p/locations/us-central1/clusters/other' }, 'us-central1', 'c')).toBe(false)
  })

  it('reads cpu count and scalar text defensively', () => {
    expect(cpuCount({ name: 'i', machineConfig: { cpuCount: 2 } })).toBe('2')
    expect(cpuCount({ name: 'i' })).toBe('—')
    expect(text(10)).toBe('10')
    expect(text(undefined)).toBe('')
  })
})
