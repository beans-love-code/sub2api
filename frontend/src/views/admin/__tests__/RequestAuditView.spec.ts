import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { formatAuditBytes, parseAuditLines, parseAuditUserIDs } from '../requestAuditUtils'

const mocks = vi.hoisted(() => ({
  getConfig: vi.fn(),
  getStatus: vi.fn(),
  listModels: vi.fn(),
  getSummary: vi.fn(),
  listFiles: vi.fn(),
  updateConfig: vi.fn(),
  createExport: vi.fn(),
  reindexLocal: vi.fn(),
  deleteFile: vi.fn(),
  deleteFiles: vi.fn(),
  deleteByFilter: vi.fn(),
  stepUpRun: vi.fn(),
  showSuccess: vi.fn(),
  showError: vi.fn(),
}))

const mountedViews: Array<{ unmount: () => void }> = []

vi.mock('@/api/admin', () => ({
  adminAPI: {
    requestAudit: mocks,
  },
}))

vi.mock('@/stores', () => ({
  useAppStore: () => ({
    showSuccess: mocks.showSuccess,
    showError: mocks.showError,
  }),
}))

vi.mock('@/composables/useStepUp', () => ({
  useStepUp: () => ({ run: mocks.stepUpRun }),
  isStepUpBlocked: () => false,
  isStepUpCancelled: () => false,
  stepUpBlockReason: () => '',
}))

vi.mock('vue-i18n', async (importOriginal) => ({
  ...(await importOriginal<typeof import('vue-i18n')>()),
  useI18n: () => ({
    locale: { value: 'zh-CN' },
    t: (key: string, params?: Record<string, unknown>) => {
      if (!params) return key
      return key.replace(/\{(\w+)\}/g, (_, token) => String(params[token] ?? `{${token}}`))
    },
  }),
}))

import RequestAuditView from '../RequestAuditView.vue'
import zhAdmin from '@/i18n/locales/zh/admin/requestAudit'
import enAdmin from '@/i18n/locales/en/admin/requestAudit'

const baseRuntime = {
  version: 3,
  capture_enabled: true,
  model_allowlist: ['gpt-4o'],
  excluded_user_ids: [42],
  capture_upstream_requests: true,
  capture_stream_events: false,
  retention_days: 30,
}

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise
    reject = rejectPromise
  })
  return { promise, resolve, reject }
}

function auditFile(id: number, requestedModel: string) {
  return {
    id,
    request_id: `request-${id}`,
    session_id: `session-${id}`,
    user_id: 1,
    api_key_id: 2,
    group_id: 3,
    account_id: null,
    protocol: 'openai',
    endpoint: '/v1/responses',
    requested_model: requestedModel,
    upstream_model: requestedModel,
    is_stream: false,
    status_code: 200,
    complete: true,
    completion_reason: 'completed',
    schema_version: 1,
    file_path: `/audit/${id}.json`,
    file_size: 100,
    sha256: `sha-${id}`,
    created_at: '2026-08-16T00:00:00Z',
    node_id: 'node-1',
    node_name: 'Node 1',
    node_ip: '127.0.0.1',
  }
}

function mountView() {
  const wrapper = mount(RequestAuditView, {
    global: {
      stubs: {
        AppLayout: { template: '<main><slot /></main>' },
        BaseDialog: {
          props: ['show', 'title'],
          template: '<div v-if="show" data-test="dialog"><h2>{{ title }}</h2><slot /><slot name="footer" /></div>',
        },
        ConfirmDialog: {
          props: ['show'],
          emits: ['confirm', 'cancel'],
          template: '<div v-if="show" data-test="confirm-dialog"><button type="button" data-test="confirm-accept" @click="$emit(\'confirm\')">confirm</button><slot /></div>',
        },
        TotpStepUpDialog: true,
        Icon: true,
        Pagination: true,
        RequestAuditModelPicker: {
          props: ['modelValue', 'mode', 'groups'],
          emits: ['update:modelValue', 'update:mode'],
          template: '<div data-test="model-picker"><button type="button" data-test="model-mode-all" @click="$emit(\'update:mode\', \'all\'); $emit(\'update:modelValue\', [])">all</button><button type="button" data-test="model-mode-selected" @click="$emit(\'update:mode\', \'selected\')">selected</button><button type="button" data-test="model-add" @click="$emit(\'update:modelValue\', [\'claude-sonnet-4\'])">add</button><span>{{ mode }} {{ modelValue.join(\',\') }}</span></div>',
        },
        RequestAuditExcludedUserPicker: {
          props: ['modelValue'],
          emits: ['update:modelValue'],
          template: '<div data-test="excluded-user-picker"><button type="button" data-test="user-add" @click="$emit(\'update:modelValue\', [99])">add user</button><span>{{ modelValue.join(\',\') }}</span></div>',
        },
      },
    },
  })
  mountedViews.push(wrapper)
  return wrapper
}

describe('RequestAuditView 配置工作台', () => {
  beforeEach(() => {
    Object.values(mocks).forEach((mock) => mock.mockReset())
    mocks.getConfig.mockResolvedValue({
      static: { enabled: true, failure_mode: 'drop', worker_count: 2, queue_size: 100, max_record_bytes: 1024, stale_open_after_seconds: 60, scan_interval_seconds: 10 },
      runtime: { ...baseRuntime, model_allowlist: [...baseRuntime.model_allowlist], excluded_user_ids: [...baseRuntime.excluded_user_ids] },
    })
    mocks.getStatus.mockResolvedValue({ enabled: true, started: true, queue_depth: 0, active_recorders: 0, spool: { active_recorders: 0, queue_depth: 0, finalized: 1, failed: 0, truncated: 0, dropped: 0 } })
    mocks.listModels.mockResolvedValue([
      { label: 'OpenAI', value: 'openai', models: [{ label: 'GPT-4o', value: 'gpt-4o', description: 'chat' }] },
      { label: 'Anthropic', value: 'anthropic', models: [{ label: 'Claude Sonnet 4', value: 'claude-sonnet-4', description: 'messages' }] },
    ])
    mocks.getSummary.mockResolvedValue({ count: 1, bytes: 100 })
    mocks.listFiles.mockResolvedValue({ items: [], total: 0, page: 1, page_size: 20, pages: 1 })
    mocks.updateConfig.mockImplementation(async (payload: unknown) => ({ ...baseRuntime, ...(payload as object) }))
    mocks.createExport.mockResolvedValue(undefined)
    mocks.reindexLocal.mockResolvedValue({ scanned: 1, indexed: 1, skipped: 0, skipped_existing: 0, mismatched: 0 })
    mocks.deleteFile.mockResolvedValue({ deleted_indexes: 1, deleted_files: 1 })
    mocks.deleteFiles.mockResolvedValue({ deleted_indexes: 1, deleted_files: 1 })
    mocks.deleteByFilter.mockResolvedValue({ deleted_files: 0, deleted_bytes: 0 })
    mocks.stepUpRun.mockImplementation((action: () => Promise<unknown>) => action())
  })

  afterEach(() => {
    mountedViews.splice(0).forEach((wrapper) => wrapper.unmount())
    vi.restoreAllMocks()
    vi.useRealTimers()
  })

  it('shows a settings trigger and removes legacy model/user textareas from the main page', async () => {
    const wrapper = mountView()
    await flushPromises()

    expect(wrapper.get('[data-test="request-audit-open-settings"]').exists()).toBe(true)
    expect(wrapper.findAll('textarea')).toHaveLength(0)
  })

  it('does not show a static-server warning when runtime capture is enabled', async () => {
    mocks.getStatus.mockResolvedValueOnce({
      enabled: false,
      started: true,
      queue_depth: 0,
      active_recorders: 0,
      spool: { active_recorders: 0, queue_depth: 0, finalized: 1, failed: 0, truncated: 0, dropped: 0 },
    })
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="request-audit-open-settings"]').trigger('click')

    expect(wrapper.text()).not.toContain('admin.requestAudit.staticDisabled')
    expect(wrapper.get('[data-test="request-audit-setting-capture"]').exists()).toBe(true)
  })

  it('labels the five processing metrics with their exact data scope', async () => {
    const wrapper = mountView()
    await flushPromises()

    const metrics = wrapper.findAll('[data-test="request-audit-metric"]')
    expect(metrics).toHaveLength(5)
    expect(metrics.map(metric => metric.text())).toEqual(expect.arrayContaining([
      expect.stringContaining('admin.requestAudit.storageMetric'),
      expect.stringContaining('admin.requestAudit.queueMetric'),
      expect.stringContaining('admin.requestAudit.activeRecordersMetric'),
      expect.stringContaining('admin.requestAudit.finalizedMetric'),
      expect.stringContaining('admin.requestAudit.failedMetric'),
    ]))
    expect(metrics.map(metric => metric.attributes('title'))).toEqual([
      'admin.requestAudit.storageMetricHint',
      'admin.requestAudit.queueMetricHint',
      'admin.requestAudit.activeRecordersMetricHint',
      'admin.requestAudit.finalizedMetricHint',
      'admin.requestAudit.failedMetricHint',
    ])
  })

  it('renders disk spool health, backlog telemetry, and deferred work', async () => {
    mocks.getStatus.mockResolvedValueOnce({
      enabled: true,
      started: true,
      queue_depth: 2,
      queue_capacity: 100,
      active_recorders: 1,
      worker_count: 2,
      spool: { active_recorders: 1, queue_depth: 2, incoming_total: 20, completed_total: 12, finalized: 12, failed: 1, truncated: 2, dropped: 0, deferred: 3 },
      spool_state: { open: 1, stale_open: 1, ready: 4, processing: 1, failed: 2, quarantine: 0, pending: 8, oldest_pending_at: '2026-08-18T11:00:00Z', oldest_pending_age_seconds: 3600 },
      rates: { ready: true, window_seconds: 30, incoming_per_second: 2, completion_per_second: 1, net_per_second: 1 },
      health: { state: 'cannot_catch_up', issues: ['backlog_growing'] },
      last_error: 'queue is full',
      last_error_at: '2026-08-18T11:59:00Z',
    })

    const wrapper = mountView()
    await flushPromises()

    const panel = wrapper.get('[data-test="request-audit-processing-pipeline"]')
    expect(panel.text()).toContain('admin.requestAudit.processingPipeline')
    expect(panel.text()).toContain('admin.requestAudit.health.cannot_catch_up')
    expect(panel.text()).toContain('admin.requestAudit.pending')
    expect(panel.text()).toContain('8')
    expect(panel.text()).toContain('admin.requestAudit.deferred')
    expect(panel.text()).toContain('3')
    expect(panel.text()).toContain('admin.requestAudit.incomingRate')
    expect(panel.text()).toContain('2.00/s')
  })

  it('polls processing status only while the page is visible', async () => {
    vi.useFakeTimers()
    let visibility: DocumentVisibilityState = 'visible'
    vi.spyOn(document, 'visibilityState', 'get').mockImplementation(() => visibility)
    const wrapper = mountView()
    await flushPromises()
    mocks.getStatus.mockClear()

    await vi.advanceTimersByTimeAsync(5000)
    await flushPromises()
    expect(mocks.getStatus).toHaveBeenCalledTimes(1)

    visibility = 'hidden'
    document.dispatchEvent(new Event('visibilitychange'))
    await vi.advanceTimersByTimeAsync(10000)
    expect(mocks.getStatus).toHaveBeenCalledTimes(1)

    visibility = 'visible'
    document.dispatchEvent(new Event('visibilitychange'))
    await flushPromises()
    expect(mocks.getStatus).toHaveBeenCalledTimes(2)

    wrapper.unmount()
    await vi.advanceTimersByTimeAsync(10000)
    expect(mocks.getStatus).toHaveBeenCalledTimes(2)
    vi.restoreAllMocks()
    vi.useRealTimers()
  })

  it('keeps settings edits in a draft until the dialog is saved', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="request-audit-open-settings"]').trigger('click')
    await wrapper.get('[data-test="request-audit-setting-capture"]').setValue(false)
    await wrapper.get('[data-test="request-audit-settings-cancel"]').trigger('click')
    await wrapper.get('[data-test="request-audit-open-settings"]').trigger('click')

    expect((wrapper.get('[data-test="request-audit-setting-capture"]').element as HTMLInputElement).checked).toBe(true)
    expect(mocks.updateConfig).not.toHaveBeenCalled()
  })

  it('serializes selected models and excluded users into the save payload', async () => {
    const wrapper = mountView()
    await flushPromises()
    await wrapper.get('[data-test="request-audit-open-settings"]').trigger('click')
    await wrapper.get('[data-test="model-mode-selected"]').trigger('click')
    await wrapper.get('[data-test="model-add"]').trigger('click')
    await wrapper.get('[data-test="user-add"]').trigger('click')
    await wrapper.get('[data-test="request-audit-settings-save"]').trigger('click')
    await flushPromises()

    expect(mocks.updateConfig).toHaveBeenCalledWith(expect.objectContaining({
      model_allowlist: ['claude-sonnet-4'],
      excluded_user_ids: [99],
    }))
  })

  it('serializes all-model mode as an empty allowlist', async () => {
    const wrapper = mountView()
    await flushPromises()
    await wrapper.get('[data-test="request-audit-open-settings"]').trigger('click')
    await wrapper.get('[data-test="model-mode-all"]').trigger('click')
    await wrapper.get('[data-test="request-audit-settings-save"]').trigger('click')
    await flushPromises()

    expect(mocks.updateConfig).toHaveBeenCalledWith(expect.objectContaining({ model_allowlist: [] }))
  })

  it('blocks saving selected-model mode when no model is selected', async () => {
    const wrapper = mountView()
    await flushPromises()
    await wrapper.get('[data-test="request-audit-open-settings"]').trigger('click')
    await wrapper.get('[data-test="model-mode-all"]').trigger('click')
    await wrapper.get('[data-test="model-mode-selected"]').trigger('click')
    await wrapper.get('[data-test="request-audit-settings-save"]').trigger('click')

    expect(mocks.updateConfig).not.toHaveBeenCalled()
    expect(wrapper.get('[data-test="request-audit-model-invalid"]').exists()).toBe(true)
  })

  it('keeps configuration actions disabled until the server config loads successfully', async () => {
    mocks.getConfig.mockRejectedValue(new Error('config unavailable'))
    const wrapper = mountView()
    await flushPromises()

    expect(wrapper.get('[data-test="request-audit-open-settings"]').attributes('disabled')).toBeDefined()
    await wrapper.get('[data-test="request-audit-open-settings"]').trigger('click')

    expect(wrapper.find('[data-test="request-audit-settings-dialog"]').exists()).toBe(false)
    expect(mocks.updateConfig).not.toHaveBeenCalled()
  })

  it('shows an unavailable placeholder instead of default configuration values when config loading fails', async () => {
    mocks.getConfig.mockRejectedValue(new Error('config unavailable'))
    const wrapper = mountView()
    await flushPromises()

    expect(wrapper.get('[data-test="request-audit-config-unavailable"]').text()).toContain('admin.requestAudit.configUnavailable')
    expect(wrapper.text()).not.toContain('admin.requestAudit.captureDisabled')
    expect(wrapper.text()).not.toContain('admin.requestAudit.keepForever')
  })
})

describe('RequestAuditView 筛选快照', () => {
  beforeEach(() => {
    Object.values(mocks).forEach((mock) => mock.mockReset())
    mocks.getConfig.mockResolvedValue({
      static: { enabled: true, failure_mode: 'drop', worker_count: 2, queue_size: 100, max_record_bytes: 1024, stale_open_after_seconds: 60, scan_interval_seconds: 10 },
      runtime: { ...baseRuntime, model_allowlist: [...baseRuntime.model_allowlist], excluded_user_ids: [...baseRuntime.excluded_user_ids] },
    })
    mocks.getStatus.mockResolvedValue({ enabled: true, started: true, queue_depth: 0, active_recorders: 0, spool: { active_recorders: 0, queue_depth: 0, finalized: 1, failed: 0, truncated: 0, dropped: 0 } })
    mocks.listModels.mockResolvedValue([
      { label: 'OpenAI', value: 'openai', models: [{ label: 'GPT-4o', value: 'gpt-4o', description: 'chat' }] },
      { label: 'Anthropic', value: 'anthropic', models: [{ label: 'Claude Sonnet 4', value: 'claude-sonnet-4', description: 'messages' }] },
    ])
    mocks.getSummary.mockResolvedValue({ count: 1, bytes: 100 })
    mocks.listFiles.mockResolvedValue({ items: [], total: 0, page: 1, page_size: 20, pages: 1 })
    mocks.createExport.mockResolvedValue(undefined)
    mocks.reindexLocal.mockResolvedValue({ scanned: 1, indexed: 1, skipped: 0, skipped_existing: 0, mismatched: 0 })
    mocks.deleteFile.mockResolvedValue({ deleted_indexes: 1, deleted_files: 1 })
    mocks.deleteFiles.mockResolvedValue({ deleted_indexes: 1, deleted_files: 1 })
    mocks.deleteByFilter.mockResolvedValue({ deleted_files: 0, deleted_bytes: 0 })
    mocks.stepUpRun.mockImplementation((action: () => Promise<unknown>) => action())
  })

  it('does not export with main-page filter edits until they are applied', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.findAll('select')[0].setValue('openai')
    await wrapper.get('[data-test="request-audit-open-export"]').trigger('click')
    const createButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.createExport')
    expect(createButton).toBeDefined()
    await createButton!.trigger('click')
    await flushPromises()

    expect(mocks.createExport).toHaveBeenCalledWith(expect.objectContaining({ filter: {} }))
  })

  it('discards canceled advanced-filter edits', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="request-audit-open-more-filters"]').trigger('click')
    const filterDialog = wrapper.get('[data-test="dialog"]')
    await filterDialog.findAll('input[inputmode="numeric"]')[0].setValue('42')
    const cancelButton = filterDialog.findAll('button').find(button => button.text() === 'common.cancel')
    expect(cancelButton).toBeDefined()
    await cancelButton!.trigger('click')
    await wrapper.get('[data-test="request-audit-open-export"]').trigger('click')
    const createButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.createExport')
    await createButton!.trigger('click')
    await flushPromises()

    expect(mocks.createExport).toHaveBeenCalledWith(expect.objectContaining({ filter: {} }))
  })

  it('uses the last applied filter for destructive actions', async () => {
    const wrapper = mountView()
    await flushPromises()

    const protocol = wrapper.findAll('select')[0]
    await protocol.setValue('openai')
    const applyButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.apply')
    await applyButton!.trigger('click')
    await flushPromises()
    await protocol.setValue('gemini')

    const deleteButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.deleteByFilter')
    await deleteButton!.trigger('click')
    await wrapper.get('[data-test="confirm-accept"]').trigger('click')
    await flushPromises()

    expect(mocks.deleteByFilter).toHaveBeenCalledWith({ protocol: 'openai' }, { all: false })
  })

  it('disables filter deletion while a new records snapshot is loading', async () => {
    const wrapper = mountView()
    await flushPromises()
    const nextFiles = deferred<any>()
    const nextSummary = deferred<{ count: number, bytes: number }>()
    mocks.listFiles.mockImplementationOnce(() => nextFiles.promise)
    mocks.getSummary.mockImplementationOnce(() => nextSummary.promise)

    const protocol = wrapper.findAll('select')[0]
    const applyButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.apply')
    const deleteButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.deleteByFilter')
    await protocol.setValue('openai')
    await applyButton!.trigger('click')

    expect(deleteButton!.attributes('disabled')).toBeDefined()

    nextFiles.resolve({ items: [], total: 0, page: 1, page_size: 20, pages: 1 })
    nextSummary.resolve({ count: 0, bytes: 0 })
    await flushPromises()

    expect(deleteButton!.attributes('disabled')).toBeUndefined()
  })

  it('keeps the confirmed filter snapshot when step-up retries a destructive action', async () => {
    const verification = deferred<void>()
    mocks.stepUpRun.mockImplementationOnce(async (action: () => Promise<unknown>) => {
      try {
        return await action()
      } catch {
        await verification.promise
        return action()
      }
    })
    mocks.deleteByFilter
      .mockRejectedValueOnce({ status: 403, code: 'STEP_UP_REQUIRED' })
      .mockResolvedValueOnce({ deleted_files: 0, deleted_bytes: 0 })
    const wrapper = mountView()
    await flushPromises()

    const protocol = wrapper.findAll('select')[0]
    const applyButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.apply')
    await protocol.setValue('openai')
    await applyButton!.trigger('click')
    await flushPromises()

    const deleteButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.deleteByFilter')
    await deleteButton!.trigger('click')
    await wrapper.get('[data-test="confirm-accept"]').trigger('click')
    await flushPromises()
    await protocol.setValue('gemini')
    await applyButton!.trigger('click')
    await flushPromises()
    verification.resolve()
    await flushPromises()

    expect(mocks.deleteByFilter).toHaveBeenNthCalledWith(1, { protocol: 'openai' }, { all: false })
    expect(mocks.deleteByFilter).toHaveBeenNthCalledWith(2, { protocol: 'openai' }, { all: false })
  })

  it('keeps the applied filter snapshot when step-up retries export creation', async () => {
    const verification = deferred<void>()
    mocks.stepUpRun.mockImplementationOnce(async (action: () => Promise<unknown>) => {
      try {
        return await action()
      } catch {
        await verification.promise
        return action()
      }
    })
    mocks.createExport
      .mockRejectedValueOnce({ status: 403, code: 'STEP_UP_REQUIRED' })
      .mockResolvedValueOnce(undefined)
    const wrapper = mountView()
    await flushPromises()

    const protocol = wrapper.findAll('select')[0]
    const applyButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.apply')
    await protocol.setValue('openai')
    await applyButton!.trigger('click')
    await flushPromises()

    await wrapper.get('[data-test="request-audit-open-export"]').trigger('click')
    const targetBytesInput = wrapper.get('input[type="number"]')
    await targetBytesInput.setValue(1048576)
    const createButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.createExport')
    await createButton!.trigger('click')
    await flushPromises()
    await protocol.setValue('gemini')
    await applyButton!.trigger('click')
    await targetBytesInput.setValue(2097152)
    await flushPromises()
    verification.resolve()
    await flushPromises()

    expect(mocks.createExport).toHaveBeenNthCalledWith(1, { filter: { protocol: 'openai' }, target_bytes: 1048576 })
    expect(mocks.createExport).toHaveBeenNthCalledWith(2, { filter: { protocol: 'openai' }, target_bytes: 1048576 })
  })

  it('keeps the newest list and summary when earlier filter requests resolve later', async () => {
    const wrapper = mountView()
    await flushPromises()

    const oldFiles = deferred<any>()
    const newFiles = deferred<any>()
    const oldSummary = deferred<{ count: number, bytes: number }>()
    const newSummary = deferred<{ count: number, bytes: number }>()
    mocks.listFiles.mockReset()
    mocks.getSummary.mockReset()
    mocks.listFiles
      .mockImplementationOnce(() => oldFiles.promise)
      .mockImplementationOnce(() => newFiles.promise)
    mocks.getSummary
      .mockImplementationOnce(() => oldSummary.promise)
      .mockImplementationOnce(() => newSummary.promise)

    const protocol = wrapper.findAll('select')[0]
    const applyButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.apply')
    await protocol.setValue('openai')
    await applyButton!.trigger('click')
    await protocol.setValue('gemini')
    await wrapper.get('[data-test="request-audit-open-more-filters"]').trigger('click')
    const advancedApplyButton = wrapper.get('[data-test="dialog"]').findAll('button').find(button => button.text() === 'admin.requestAudit.apply')
    await advancedApplyButton!.trigger('click')

    expect(mocks.listFiles).toHaveBeenCalledTimes(2)
    expect(mocks.getSummary).toHaveBeenCalledTimes(2)

    newFiles.resolve({ items: [auditFile(202, 'gemini-2.5-pro')], total: 1, page: 1, page_size: 20, pages: 1 })
    newSummary.resolve({ count: 2, bytes: 200 })
    await flushPromises()
    oldFiles.resolve({ items: [auditFile(101, 'gpt-4o')], total: 1, page: 1, page_size: 20, pages: 1 })
    oldSummary.resolve({ count: 1, bytes: 100 })
    await flushPromises()

    expect(wrapper.text()).toContain('#202')
    expect(wrapper.text()).not.toContain('#101')
    expect(wrapper.text()).toContain('2 admin.requestAudit.records')
  })

  it('keeps the previous snapshot when the next list request fails', async () => {
    mocks.listFiles.mockResolvedValue({ items: [auditFile(101, 'gpt-4o')], total: 1, page: 1, page_size: 20, pages: 1 })
    const wrapper = mountView()
    await flushPromises()
    mocks.listFiles.mockRejectedValueOnce(new Error('list unavailable'))
    mocks.getSummary.mockResolvedValueOnce({ count: 9, bytes: 900 })

    const protocol = wrapper.findAll('select')[0]
    const applyButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.apply')
    await protocol.setValue('openai')
    await applyButton!.trigger('click')
    await flushPromises()

    expect(wrapper.text()).toContain('#101')
    expect(wrapper.text()).toContain('1 admin.requestAudit.records')
    expect(wrapper.find('[data-test="request-audit-active-filters"]').exists()).toBe(false)
  })

  it('keeps the previous snapshot when the next summary request fails', async () => {
    mocks.listFiles.mockResolvedValue({ items: [auditFile(101, 'gpt-4o')], total: 1, page: 1, page_size: 20, pages: 1 })
    const wrapper = mountView()
    await flushPromises()
    mocks.listFiles.mockResolvedValueOnce({ items: [auditFile(202, 'gemini-2.5-pro')], total: 1, page: 1, page_size: 20, pages: 1 })
    mocks.getSummary.mockRejectedValueOnce(new Error('summary unavailable'))

    const protocol = wrapper.findAll('select')[0]
    const applyButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.apply')
    await protocol.setValue('gemini')
    await applyButton!.trigger('click')
    await flushPromises()

    expect(wrapper.text()).toContain('#101')
    expect(wrapper.text()).not.toContain('#202')
    expect(wrapper.text()).toContain('1 admin.requestAudit.records')
    expect(wrapper.find('[data-test="request-audit-active-filters"]').exists()).toBe(false)
  })

  it('refreshes the summary after rebuilding the local index', async () => {
    const wrapper = mountView()
    await flushPromises()
    mocks.getSummary.mockResolvedValueOnce({ count: 9, bytes: 900 })

    const reindexButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.reindex')
    await reindexButton!.trigger('click')
    await flushPromises()

    expect(mocks.getSummary).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).toContain('9 admin.requestAudit.records')
  })

  it('refreshes the summary after deleting a record', async () => {
    mocks.listFiles.mockResolvedValue({ items: [auditFile(101, 'gpt-4o')], total: 1, page: 1, page_size: 20, pages: 1 })
    const wrapper = mountView()
    await flushPromises()
    mocks.getSummary.mockResolvedValueOnce({ count: 0, bytes: 0 })

    const deleteButton = wrapper.findAll('button').find(button => button.text() === 'admin.requestAudit.table.delete')
    await deleteButton!.trigger('click')
    await wrapper.get('[data-test="confirm-accept"]').trigger('click')
    await flushPromises()

    expect(mocks.getSummary).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).toContain('0 admin.requestAudit.records')
  })

  it('stacks advanced-filter footer actions on narrow screens', async () => {
    const wrapper = mountView()
    await flushPromises()
    await wrapper.get('[data-test="request-audit-open-more-filters"]').trigger('click')

    expect(wrapper.get('[data-test="request-audit-filter-footer"]').classes()).toContain('flex-col')
    expect(wrapper.get('[data-test="request-audit-filter-footer-actions"]').classes()).toContain('grid-cols-2')
  })
})

describe('RequestAuditView translations', () => {
  it.each([
    ['zh', zhAdmin.requestAudit],
    ['en', enAdmin.requestAudit],
  ])('defines the new settings and picker labels in %s', (_locale, messages) => {
    const required = [
      'openSettings',
      'settingsTitle',
      'modelScope',
      'selectedModels',
      'modelsRequired',
      'storageMetric',
      'storageMetricHint',
      'queueMetric',
      'queueMetricHint',
      'activeRecordersMetric',
      'activeRecordersMetricHint',
      'finalizedMetric',
      'finalizedMetricHint',
      'failedMetric',
      'failedMetricHint',
      'searchModels',
      'addModel',
      'searchUsers',
      'unknownUser',
      'moreFilters',
      'exportDialogTitle',
      'configUnavailable',
    ]

    for (const key of required) {
      expect(messages).toHaveProperty(key)
      expect(messages[key as keyof typeof messages]).toBeTruthy()
    }
  })
})

describe('RequestAuditView helpers', () => {
  it('normalizes multiline allowlists without duplicate or empty values', () => {
    expect(parseAuditLines('gpt-4o\n\n gpt-4o-mini \n gpt-4o')).toEqual(['gpt-4o', 'gpt-4o-mini'])
  })

  it('formats audit storage sizes for the compact status cards', () => {
    expect(formatAuditBytes(0)).toBe('0 B')
    expect(formatAuditBytes(1024)).toBe('1.0 KiB')
    expect(formatAuditBytes(1024 * 1024 * 2.5)).toBe('2.5 MiB')
  })

  it('keeps only unique positive integer user IDs', () => {
    expect(parseAuditUserIDs('1\n0\n-3\n2.5\nfoo\n1\n42')).toEqual([1, 42])
  })
})
