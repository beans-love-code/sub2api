import { beforeEach, describe, expect, it, vi } from 'vitest'

const { get, put } = vi.hoisted(() => ({ get: vi.fn(), put: vi.fn() }))

vi.mock('@/api/client', () => ({ apiClient: { get, put } }))

import {
  getAutoTransferBatchDetail,
  getAutoTransferBatches,
  getAutoTransferConfig,
  getAutoTransferOverview,
  updateAutoTransferConfig,
} from '@/api/admin/groups'

describe('admin group auto-transfer API', () => {
  beforeEach(() => {
    get.mockReset()
    put.mockReset()
    get.mockResolvedValue({ data: { use_group_id: 1, archive_group_id: 4, enabled: true, standby_groups: [], end_conditions: [], tie_window_seconds: 86400 } })
    put.mockResolvedValue({ data: { use_group_id: 1, archive_group_id: 4, enabled: true, standby_groups: [], end_conditions: [], tie_window_seconds: 86400 } })
  })

  it('loads configuration from the group-scoped endpoint', async () => {
    await getAutoTransferConfig(7)
    expect(get).toHaveBeenCalledWith('/admin/groups/7/auto-transfer')
  })

  it('normalizes nullable collection fields from legacy empty config responses', async () => {
    get.mockResolvedValueOnce({
      data: {
        use_group_id: 7,
        archive_group_id: null,
        enabled: false,
        standby_groups: null,
        end_conditions: null,
        tie_window_seconds: null,
      },
    })

    const config = await getAutoTransferConfig(7)

    expect(config.standby_groups).toEqual([])
    expect(config.end_conditions).toEqual([])
    expect(config.tie_window_seconds).toBe(86400)
    expect(config.archive_group_id).toBeNull()
  })

  it('saves enabled state, standby group IDs, archive group and lifecycle policy', async () => {
    await updateAutoTransferConfig(7, {
      enabled: true,
      standby_group_ids: [8, 9],
      archive_group_id: 10,
      end_conditions: ['all_rate_limited', 'all_temp_cooling'],
      tie_window_seconds: 3600,
    })
    expect(put).toHaveBeenCalledWith('/admin/groups/7/auto-transfer', {
      enabled: true,
      standby_group_ids: [8, 9],
      archive_group_id: 10,
      end_conditions: ['all_rate_limited', 'all_temp_cooling'],
      tie_window_seconds: 3600,
    })
  })

  it('loads operation overview with source group filter', async () => {
    await getAutoTransferOverview(7, {
      date: '2026-08-07',
      timezone: 'Asia/Shanghai',
      sourceGroupID: 20,
    })

    expect(get).toHaveBeenCalledWith('/admin/groups/7/auto-transfer/overview', {
      params: { date: '2026-08-07', timezone: 'Asia/Shanghai', source_group_id: 20 },
    })
  })

  it('normalizes missing source stats from legacy overview responses', async () => {
    get.mockResolvedValueOnce({
      data: {
        daily: {
          request_count: 0,
          total_tokens: 0,
          actual_cost: 0,
          transfer_count: 0,
          transferred_account_count: 0,
        },
      },
    })

    const overview = await getAutoTransferOverview(7)

    expect(overview.source_stats).toEqual([])
  })

  it('loads paginated operation batches with source group filter', async () => {
    await getAutoTransferBatches(7, {
      date: '2026-08-07',
      timezone: 'UTC',
      sourceGroupID: 20,
      page: 2,
      pageSize: 50,
    })

    expect(get).toHaveBeenCalledWith('/admin/groups/7/auto-transfer/batches', {
      params: { date: '2026-08-07', timezone: 'UTC', source_group_id: 20, page: 2, page_size: 50 },
    })
  })

  it('loads batch detail for a local day', async () => {
    await getAutoTransferBatchDetail(7, 99, { date: '2026-08-07', timezone: 'UTC' })

    expect(get).toHaveBeenCalledWith('/admin/groups/7/auto-transfer/batches/99', {
      params: { date: '2026-08-07', timezone: 'UTC' },
    })
  })
})
