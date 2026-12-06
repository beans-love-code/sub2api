import { beforeEach, describe, expect, it, vi } from 'vitest'

const client = vi.hoisted(() => ({
  get: vi.fn(),
  put: vi.fn(),
  post: vi.fn(),
  delete: vi.fn(),
}))

vi.mock('@/api/client', () => ({ apiClient: client }))

import baiduNetdiskAPI, { type BaiduNetdiskUploadRetryResult } from '../baiduNetdisk'

describe('Baidu Netdisk admin API', () => {
  beforeEach(() => {
    Object.values(client).forEach((mock) => mock.mockReset())
  })

  it('uses the OOB authorization endpoints without accepting account credentials', async () => {
    client.post.mockResolvedValue({ data: {} })

    await baiduNetdiskAPI.beginAuthorization(7)
    await baiduNetdiskAPI.completeAuthorization('state-1', 'code-1')

    expect(client.post).toHaveBeenNthCalledWith(1, '/admin/baidu-netdisk/auth/start', { account_id: 7 })
    expect(client.post).toHaveBeenNthCalledWith(2, '/admin/baidu-netdisk/auth/complete', {
      state: 'state-1',
      code: 'code-1',
    })
  })

  it('updates the explicit account enable gate', async () => {
    client.put.mockResolvedValue({ data: { id: 7, enabled: false } })

    await baiduNetdiskAPI.setAccountEnabled(7, false)

    expect(client.put).toHaveBeenCalledWith('/admin/baidu-netdisk/accounts/7/enabled', { enabled: false })
  })

  it('loads and updates the account remote root without exposing credentials', async () => {
    client.get.mockResolvedValue({ data: [{ id: 7, name: '网盘 A', remote_root: '/apps/sub2api' }] })
    client.put.mockResolvedValue({ data: { id: 7, name: '网盘 A', remote_root: '/apps/archive' } })

    const accounts = await baiduNetdiskAPI.listAccounts()
    const updated = await baiduNetdiskAPI.setAccountRemoteRoot(7, '/apps/archive')

    expect(accounts[0].remote_root).toBe('/apps/sub2api')
    expect(client.put).toHaveBeenCalledWith('/admin/baidu-netdisk/accounts/7/remote-root', { remote_root: '/apps/archive' })
    expect(updated.remote_root).toBe('/apps/archive')
    expect(JSON.stringify(client.put.mock.calls[0][1])).not.toMatch(/password|token|secret/i)
  })

  it('retries one failed upload job through the sensitive write endpoint', async () => {
    client.post.mockResolvedValue({
      data: { disposition: 'job_requeued', job: { id: 42, status: 'ready' } },
    })

    const result: BaiduNetdiskUploadRetryResult = await baiduNetdiskAPI.retryJob(42)

    expect(client.post).toHaveBeenCalledWith('/admin/baidu-netdisk/jobs/42/retry')
    expect(result.disposition).toBe('job_requeued')
    expect(result.job?.id).toBe(42)
  })

  it('returns retired jobs as explicit replanning results', async () => {
    client.post.mockResolvedValue({
      data: {
        disposition: 'requeued_for_replanning',
        retired_job_id: 42,
        requeued_item_ids: [33],
      },
    })

    const result: BaiduNetdiskUploadRetryResult = await baiduNetdiskAPI.retryJob(42)

    expect(result).toEqual({
      disposition: 'requeued_for_replanning',
      retired_job_id: 42,
      requeued_item_ids: [33],
    })
  })

  it('loads exact upload and cleanup counts from the summary endpoint', async () => {
    client.get.mockResolvedValue({
      data: { active_upload_jobs: 12, cleanup_pending: 7, cleanup_completed: 91 },
    })

    const summary = await baiduNetdiskAPI.getSummary()

    expect(client.get).toHaveBeenCalledWith('/admin/baidu-netdisk/summary')
    expect(summary.cleanup_pending).toBe(7)
  })

  it('accepts V2 batch upload jobs that omit the legacy item id', async () => {
    const batchJob = {
      id: 88,
      account_id: 7,
      remote_path: '/apps/sub2api/gpt-5/2026-08-17.tar.gz',
      size: 4096,
      sha256: 'batch-digest',
      status: 'ready',
      attempts: 1,
      cleanup_attempts: 0,
      created_at: '2026-08-17T00:00:00Z',
      updated_at: '2026-08-17T00:00:00Z',
    }
    client.get.mockResolvedValue({ data: [batchJob] })

    const jobs = await baiduNetdiskAPI.listJobs()

    expect(jobs).toEqual([batchJob])
    expect(jobs[0]).not.toHaveProperty('item_id')
  })

  it('loads unmatched routing counts and retries at most one thousand records', async () => {
    client.get.mockResolvedValue({ data: { unmatched_models: { 'gpt-new': 4 } } })
    client.post.mockResolvedValue({
      data: { routed: 3, paused: 1, unmatched_models: { 'gpt-new': 1 } },
    })

    const summary = await baiduNetdiskAPI.listUnmatchedRouting()
    const retried = await baiduNetdiskAPI.retryUnmatchedRouting(['gpt-new'], 1000)

    expect(client.get).toHaveBeenCalledWith('/admin/baidu-netdisk/routing/unmatched')
    expect(client.post).toHaveBeenCalledWith('/admin/baidu-netdisk/routing/retry', {
      models: ['gpt-new'],
      limit: 1000,
    })
    expect(summary.unmatched_models['gpt-new']).toBe(4)
    expect(retried.unmatched_models?.['gpt-new']).toBe(1)
  })

  it('uses the account configuration flow without exposing secret key material', async () => {
    client.post.mockResolvedValue({ data: { id: 8, name: '新账号', secret_key_configured: true, enabled: false } })
    client.get.mockResolvedValue({ data: { id: 8, name: '新账号', secret_key_configured: true, version: 1 } })
    client.put.mockResolvedValue({ data: { id: 8, name: '新账号', secret_key_configured: true, version: 2 } })

    const input = {
      name: '新账号',
      app_key: 'app-key',
      secret_key: 'secret-key',
      redirect_uri: 'oob',
      account_type_mode: 'auto' as const,
      configured_account_type: '',
      remote_root: '/apps/sub2api',
      upload_concurrency: 4,
      part_size_bytes: 4 * 1024 * 1024,
    }
    const created = await baiduNetdiskAPI.createAccountConfig(input)
    const loaded = await baiduNetdiskAPI.getAccountConfig(8)
    const updated = await baiduNetdiskAPI.updateAccountConfig(8, { ...input, secret_key: '', version: 1 })

    expect(client.post).toHaveBeenCalledWith('/admin/baidu-netdisk/accounts', input)
    expect(client.get).toHaveBeenCalledWith('/admin/baidu-netdisk/accounts/8')
    expect(client.put).toHaveBeenCalledWith('/admin/baidu-netdisk/accounts/8', { ...input, secret_key: '', version: 1 })
    expect(created.secret_key_configured).toBe(true)
    expect(loaded).not.toHaveProperty('secret_key')
    expect(updated).not.toHaveProperty('secret_key')
  })

  it('loads and updates shared runtime settings and keeps the check interval read-only', async () => {
    client.get.mockResolvedValue({ data: {
      auto_upload_enabled: false,
      compression_concurrency: 2,
      upload_buffer_budget_bytes: 134217728,
      local_archive_max_bytes: 4294967296,
      check_interval_seconds: 1800,
    } })
    client.put.mockResolvedValue({ data: {
      auto_upload_enabled: true,
      compression_concurrency: 3,
      upload_buffer_budget_bytes: 134217728,
      local_archive_max_bytes: 4294967296,
      check_interval_seconds: 1800,
    } })

    const current = await baiduNetdiskAPI.getRuntimeSettings()
    const updated = await baiduNetdiskAPI.updateRuntimeSettings({ auto_upload_enabled: true, compression_concurrency: 3 })

    expect(client.get).toHaveBeenCalledWith('/admin/baidu-netdisk/runtime-settings')
    expect(client.put).toHaveBeenCalledWith('/admin/baidu-netdisk/runtime-settings', { auto_upload_enabled: true, compression_concurrency: 3 })
    expect(current.check_interval_seconds).toBe(1800)
    expect(updated.auto_upload_enabled).toBe(true)
  })

  it('creates an idempotent manual upload round and reads round/controller status', async () => {
    client.post.mockResolvedValue({ data: { round_id: 8, created: true, round: { id: 8, trigger: 'manual', status: 'pending' } } })
    client.get
      .mockResolvedValueOnce({ data: { active: true, round: { id: 8, trigger: 'manual', status: 'running' } } })
      .mockResolvedValueOnce({ data: { id: 8, trigger: 'manual', status: 'completed' } })
      .mockResolvedValueOnce({ data: { state: 'running', active_round_id: 8, accounts: [] } })

    const created = await baiduNetdiskAPI.createUploadRound()
    const active = await baiduNetdiskAPI.getActiveUploadRound()
    const round = await baiduNetdiskAPI.getUploadRound(8)
    const status = await baiduNetdiskAPI.getUploadStatus()

    expect(client.post).toHaveBeenCalledWith('/admin/baidu-netdisk/upload-rounds')
    expect(client.get).toHaveBeenNthCalledWith(1, '/admin/baidu-netdisk/upload-rounds/active')
    expect(client.get).toHaveBeenNthCalledWith(2, '/admin/baidu-netdisk/upload-rounds/8')
    expect(client.get).toHaveBeenNthCalledWith(3, '/admin/baidu-netdisk/upload-status')
    expect(created.round_id).toBe(8)
    expect(active.active).toBe(true)
    expect(round.status).toBe('completed')
    expect(status.state).toBe('running')
  })
})
