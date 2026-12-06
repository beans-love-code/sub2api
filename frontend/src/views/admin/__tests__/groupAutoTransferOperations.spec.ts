import { describe, expect, it } from 'vitest'
import {
  AUTO_TRANSFER_END_CONDITIONS,
  AUTO_TRANSFER_DIALOG_PANEL_CLASS,
  AUTO_TRANSFER_OPS_LAYOUT_CLASS,
  buildAutoTransferSourceOptions,
  defaultAutoTransferOperationDate,
  formatAutoTransferDuration,
  getAutoTransferBatchStatusTone,
} from '@/views/admin/groupAutoTransferOperations'

describe('group auto-transfer operation helpers', () => {
  it('formats the local date for operation queries', () => {
    const date = new Date(2026, 7, 7, 9, 30, 0)

    expect(defaultAutoTransferOperationDate(date)).toBe('2026-08-07')
  })

  it('formats batch lifetime in compact units', () => {
    expect(formatAutoTransferDuration(45)).toBe('45s')
    expect(formatAutoTransferDuration(3_660)).toBe('1h 1m')
    expect(formatAutoTransferDuration(93_600)).toBe('1d 2h')
  })

  it('exposes all supported end conditions in a stable order', () => {
    expect(AUTO_TRANSFER_END_CONDITIONS).toEqual([
      'all_rate_limited',
      'all_overloaded',
      'all_temp_cooling',
      'all_disabled_or_expired',
      'all_unschedulable',
    ])
  })

  it('maps batch lifecycle status to quiet dashboard tones', () => {
    expect(getAutoTransferBatchStatusTone('active')).toContain('emerald')
    expect(getAutoTransferBatchStatusTone('ended')).toContain('amber')
    expect(getAutoTransferBatchStatusTone('superseded')).toContain('gray')
  })

  it('builds source options from standby config, stats, and selected source', () => {
    const options = buildAutoTransferSourceOptions({
      standbyGroups: [
        { group_id: 20, group_name: 'B' },
        { group_id: 30, group_name: 'C' },
      ],
      sourceStats: [
        { source_group_id: 40, source_group_name: 'Old D' },
        { source_group_id: 20, source_group_name: 'Duplicate B' },
      ],
      selectedSourceID: 50,
      groupNameByID: (id) => (id === 50 ? 'Selected E' : ''),
    })

    expect(options).toEqual([
      { id: 20, name: 'B' },
      { id: 30, name: 'C' },
      { id: 40, name: 'Old D' },
      { id: 50, name: 'Selected E' },
    ])
  })

  it('defines a desktop ops-console layout for the modal', () => {
    expect(AUTO_TRANSFER_DIALOG_PANEL_CLASS).toContain('max-w-[min(1840px,calc(100vw-32px))]')
    expect(AUTO_TRANSFER_OPS_LAYOUT_CLASS).toContain('xl:grid-cols-[minmax(360px,0.9fr)_minmax(0,1.5fr)]')
  })
})
