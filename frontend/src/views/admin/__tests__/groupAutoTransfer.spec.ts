import { describe, expect, it } from 'vitest'
import {
  filterAutoTransferArchiveCandidates,
  filterAutoTransferCandidates,
  getAutoTransferRole,
} from '@/views/admin/groupAutoTransfer'

const group = (overrides: Record<string, unknown> = {}) => ({
  id: 1,
  name: 'group',
  description: null,
  platform: 'openai' as const,
  status: 'active' as const,
  auto_transfer_role: 'none',
  auto_transfer_use_group_id: undefined,
  auto_transfer_needs_replenishment: false,
  ...overrides,
}) as any

describe('group auto-transfer view rules', () => {
  it('exposes replenishment as a distinct role', () => {
    expect(getAutoTransferRole(group({ auto_transfer_role: 'standby', auto_transfer_needs_replenishment: true }))).toBe('needs_replenishment')
    expect(getAutoTransferRole(group({ auto_transfer_role: 'use' }))).toBe('use')
  })

  it('keeps only same-platform, non-composite, unbound candidates', () => {
    const use = group({ id: 10 })
    const candidates = filterAutoTransferCandidates([
      group({ id: 10 }),
      group({ id: 11, name: 'same' }),
      group({ id: 12, platform: 'anthropic' }),
      group({ id: 13, platform: 'composite' }),
      group({ id: 14, auto_transfer_role: 'use' }),
      group({ id: 15, auto_transfer_role: 'standby', auto_transfer_use_group_id: 99 }),
      group({ id: 16, status: 'inactive' }),
      group({ id: 17, status: 'inactive' }),
    ], use, [17])

    expect(candidates.map((item) => item.id)).toEqual([11, 17])
  })

  it('keeps archive candidates outside the use and standby sets', () => {
    const use = group({ id: 10 })
    const candidates = filterAutoTransferArchiveCandidates([
      group({ id: 10 }),
      group({ id: 11, name: 'archive' }),
      group({ id: 12, platform: 'anthropic' }),
      group({ id: 13, platform: 'composite' }),
      group({ id: 14, auto_transfer_role: 'use' }),
      group({ id: 15, auto_transfer_role: 'standby', auto_transfer_use_group_id: 10 }),
      group({ id: 16, status: 'inactive' }),
      group({ id: 17, status: 'inactive' }),
    ], use, [15], 17)

    expect(candidates.map((item) => item.id)).toEqual([11, 17])
  })
})
