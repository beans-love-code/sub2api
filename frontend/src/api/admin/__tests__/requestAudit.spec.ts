import { beforeEach, describe, expect, it, vi } from 'vitest'

const client = vi.hoisted(() => ({
  get: vi.fn(),
  put: vi.fn(),
  post: vi.fn(),
  delete: vi.fn(),
}))

vi.mock('@/api/client', () => ({ apiClient: client }))

import requestAuditAPI, {
  type RequestAuditFileFilter,
  type RequestAuditFileIndex,
  type RequestAuditExportTask,
} from '../requestAudit'

describe('request audit admin API', () => {
  beforeEach(() => {
    Object.values(client).forEach((mock) => mock.mockReset())
  })

  it('loads config, processing status and model options from the request-audit namespace', async () => {
    const modelGroups = [{
      label: 'OpenAI',
      value: 'openai',
      models: [{ label: 'gpt-4o', value: 'gpt-4o', description: 'chat' }],
    }]
    client.get.mockResolvedValueOnce({ data: { static: {}, runtime: {} } })
    client.get.mockResolvedValueOnce({ data: { enabled: true } })
    client.get.mockResolvedValueOnce({ data: modelGroups })

    await requestAuditAPI.getConfig()
    await requestAuditAPI.getStatus()
    const models = await requestAuditAPI.listModels()

    expect(client.get).toHaveBeenNthCalledWith(1, '/admin/request-audit/config')
    expect(client.get).toHaveBeenNthCalledWith(2, '/admin/request-audit/status')
    expect(client.get).toHaveBeenNthCalledWith(3, '/admin/request-audit/models')
    expect(models).toEqual(modelGroups)
  })

  it('maps file filters to query parameters for aggregate and paginated endpoints', async () => {
    const from = '2026-08-01T00:00:00Z'
    const to = '2026-08-14T23:59:59Z'
    const filter: RequestAuditFileFilter = {
      protocol: 'openai',
      requested_model: 'gpt-4o',
      user_id: 7,
      api_key_id: 8,
      group_id: 9,
      request_id: 'req-1',
      session_id: 'session-1',
      node_id: 'node-a',
      created_from: from,
      created_to: to,
    }
    client.get.mockResolvedValue({ data: { count: 1, bytes: 10, items: [], total: 0 } })

    await requestAuditAPI.getSummary(filter)
    await requestAuditAPI.getTree(filter)
    await requestAuditAPI.getNodes(filter)
    await requestAuditAPI.listFiles(filter, 2, 50)

    const expectedParams = {
      protocol: 'openai',
      model: 'gpt-4o',
      user_id: 7,
      api_key_id: 8,
      group_id: 9,
      request_id: 'req-1',
      session_id: 'session-1',
      node_id: 'node-a',
      created_from: from,
      created_to: to,
    }
    expect(client.get).toHaveBeenNthCalledWith(1, '/admin/request-audit/summary', { params: expectedParams })
    expect(client.get).toHaveBeenNthCalledWith(2, '/admin/request-audit/tree', { params: expectedParams })
    expect(client.get).toHaveBeenNthCalledWith(3, '/admin/request-audit/nodes', { params: expectedParams })
    expect(client.get).toHaveBeenNthCalledWith(4, '/admin/request-audit/files', {
      params: { ...expectedParams, page: 2, page_size: 50 },
    })
  })

  it('updates runtime config and exposes file detail and deletion operations', async () => {
    const runtime = { version: 1, capture_enabled: true, model_allowlist: ['gpt-4o'], excluded_user_ids: [] }
    const detail = { index: { id: 10 } as RequestAuditFileIndex, record: { schema_version: 2 } }
    client.put.mockResolvedValue({ data: runtime })
    client.get.mockResolvedValue({ data: detail })
    client.delete.mockResolvedValue({ data: { deleted_indexes: 1, deleted_files: 1 } })
    client.post.mockResolvedValue({ data: { deleted_indexes: 2, deleted_files: 2 } })

    await requestAuditAPI.updateConfig(runtime)
    await requestAuditAPI.getFile(10)
    await requestAuditAPI.deleteFile(10)
    await requestAuditAPI.deleteFiles([10, 11])
    await requestAuditAPI.deleteByFilter({ protocol: 'anthropic' })
    await requestAuditAPI.reindexLocal()

    expect(client.put).toHaveBeenCalledWith('/admin/request-audit/config', runtime)
    expect(client.get).toHaveBeenCalledWith('/admin/request-audit/files/10')
    expect(client.delete).toHaveBeenCalledWith('/admin/request-audit/files/10')
    expect(client.post).toHaveBeenNthCalledWith(1, '/admin/request-audit/delete', { ids: [10, 11] })
    expect(client.post).toHaveBeenNthCalledWith(2, '/admin/request-audit/delete-by-filter', undefined, {
      params: { protocol: 'anthropic' },
    })
    expect(client.post).toHaveBeenNthCalledWith(3, '/admin/request-audit/reindex-local')
  })

  it('creates, polls, cancels, retries and lists export chunks', async () => {
    const filter: RequestAuditFileFilter = { requested_model: 'gpt-4o' }
    const task = { id: 42, status: 'queued' } as RequestAuditExportTask
    client.post.mockResolvedValue({ data: task })
    client.get.mockResolvedValue({ data: task })

    await requestAuditAPI.createExport({ filter, target_bytes: 1 << 20 })
    await requestAuditAPI.getExport(42)
    await requestAuditAPI.cancelExport(42)
    await requestAuditAPI.retryExport(42)
    await requestAuditAPI.listExportChunks(42)

    expect(client.post).toHaveBeenNthCalledWith(1, '/admin/request-audit/exports', {
      filter,
      target_bytes: 1 << 20,
    })
    expect(client.get).toHaveBeenCalledWith('/admin/request-audit/exports/42')
    expect(client.post).toHaveBeenNthCalledWith(2, '/admin/request-audit/exports/42/cancel')
    expect(client.post).toHaveBeenNthCalledWith(3, '/admin/request-audit/exports/42/retry')
    expect(client.get).toHaveBeenCalledWith('/admin/request-audit/exports/42/chunks')
  })

  it('downloads an export chunk as a Blob without buffering or parsing JSON', async () => {
    const blob = new Blob(['gzip bytes'], { type: 'application/gzip' })
    client.get.mockResolvedValue({ data: blob })

    const result = await requestAuditAPI.downloadExportChunk(42, 3)

    expect(client.get).toHaveBeenCalledWith('/admin/request-audit/exports/42/chunks/3/download', {
      responseType: 'blob',
    })
    expect(result).toBe(blob)
  })
})
