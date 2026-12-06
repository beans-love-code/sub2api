import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
  listAccounts: vi.fn(),
  listModelGroups: vi.fn(),
  listAuditModels: vi.fn(),
  listJobs: vi.fn(),
  getSummary: vi.fn(),
  listUnmatchedRouting: vi.fn(),
  retryUnmatchedRouting: vi.fn(),
  setAccountEnabled: vi.fn(),
  setAccountRemoteRoot: vi.fn(),
  retryJob: vi.fn(),
  beginAuthorization: vi.fn(),
  completeAuthorization: vi.fn(),
  createModelGroup: vi.fn(),
  updateModelGroup: vi.fn(),
  deleteModelGroup: vi.fn(),
  createAccountConfig: vi.fn(),
  getAccountConfig: vi.fn(),
  updateAccountConfig: vi.fn(),
  getRuntimeSettings: vi.fn(),
  updateRuntimeSettings: vi.fn(),
  createUploadRound: vi.fn(),
  getActiveUploadRound: vi.fn(),
  getUploadRound: vi.fn(),
  getUploadStatus: vi.fn(),
  showSuccess: vi.fn(),
  showError: vi.fn(),
}))

vi.mock('@/api/admin', () => ({
  adminAPI: {
    baiduNetdisk: mocks,
    requestAudit: { listModels: mocks.listAuditModels },
  },
}))
vi.mock('@/stores', () => ({
  useAppStore: () => ({ showSuccess: mocks.showSuccess, showError: mocks.showError }),
}))
vi.mock('@/composables/useStepUp', () => ({
  useStepUp: () => ({ run: (action: () => Promise<unknown>) => action() }),
  isStepUpBlocked: () => false,
  isStepUpCancelled: () => false,
  stepUpBlockReason: () => '',
}))
vi.mock('vue-i18n', async (importOriginal) => ({
  ...(await importOriginal<typeof import('vue-i18n')>()),
  useI18n: () => ({ t: (_key: string, fallback: string) => fallback }),
}))

import BaiduNetdiskUploadView from '../BaiduNetdiskUploadView.vue'

const account = {
  id: 7,
  name: '网盘 A',
  uid: 'uid-7',
  enabled: true,
  status: 'authorized',
  quota_total: 1024,
  quota_used: 128,
  quota_remaining: 896,
  remote_root: '/apps/sub2api',
  created_at: '2026-08-15T00:00:00Z',
  updated_at: '2026-08-15T00:00:00Z',
}

const failedJob = {
  id: 42,
  item_id: 11,
  account_id: 7,
  remote_path: '/apps/sub2api/gpt-5/audit.tar.gz',
  size: 100,
  sha256: 'digest',
  status: 'failed',
  attempts: 2,
  last_error: 'network timeout',
  created_at: '2026-08-15T00:00:00Z',
  updated_at: '2026-08-15T00:00:00Z',
}

function mountView() {
  return mount(BaiduNetdiskUploadView, {
    global: {
      stubs: {
        AppLayout: { template: '<main><slot /></main>' },
        BaseDialog: { props: ['show'], template: '<div v-if="show" v-bind="$attrs"><slot /><slot name="footer" /></div>' },
        Toggle: {
          props: ['modelValue', 'disabled', 'dataTest'],
          emits: ['update:modelValue'],
          template: '<button :data-test="dataTest || \'account-toggle\'" :aria-checked="String(modelValue)" :disabled="disabled" @click="$emit(\'update:modelValue\', !modelValue)">toggle</button>',
        },
        TotpStepUpDialog: true,
        Icon: true,
        RequestAuditModelPicker: {
          props: ['modelValue', 'groups', 'showMode', 'title', 'hint'],
          emits: ['update:modelValue'],
          template: '<div data-test="baidu-model-picker"><span data-test="baidu-selected-models">{{ modelValue.join(\',\') }}</span><button type="button" data-test="baidu-select-model" @click="$emit(\'update:modelValue\', [\'claude-sonnet-4\'])">select</button><button type="button" data-test="baidu-clear-models" @click="$emit(\'update:modelValue\', [])">clear</button></div>',
        },
      },
    },
  })
}

describe('BaiduNetdiskUploadView', () => {
  beforeEach(() => {
    Object.values(mocks).forEach((mock) => mock.mockReset())
    mocks.listAccounts.mockResolvedValue([{ ...account }])
    mocks.getAccountConfig.mockResolvedValue({ ...account, secret_key_configured: true, redirect_uri: 'oob', account_type_mode: 'auto', upload_concurrency: 4, part_size_bytes: 4 * 1024 * 1024, version: 1 })
    mocks.createAccountConfig.mockResolvedValue({ ...account, id: 8, name: '新账号', secret_key_configured: true, redirect_uri: 'oob', account_type_mode: 'auto', upload_concurrency: 4, part_size_bytes: 4 * 1024 * 1024, version: 1 })
    mocks.updateAccountConfig.mockResolvedValue({ ...account, secret_key_configured: true, redirect_uri: 'oob', account_type_mode: 'auto', upload_concurrency: 4, part_size_bytes: 4 * 1024 * 1024, version: 2 })
    mocks.getRuntimeSettings.mockResolvedValue({ auto_upload_enabled: false, compression_concurrency: 2, upload_buffer_budget_bytes: 134217728, local_archive_max_bytes: 4294967296, check_interval_seconds: 1800 })
    mocks.updateRuntimeSettings.mockImplementation(async (input) => ({ auto_upload_enabled: false, compression_concurrency: 2, upload_buffer_budget_bytes: 134217728, local_archive_max_bytes: 4294967296, check_interval_seconds: 1800, ...input }))
    mocks.createUploadRound.mockResolvedValue({ round_id: 8, created: true, round: { id: 8, trigger: 'manual', status: 'pending' } })
    mocks.getActiveUploadRound.mockResolvedValue({ active: false })
    mocks.getUploadRound.mockResolvedValue({ id: 8, trigger: 'manual', status: 'pending' })
    mocks.getUploadStatus.mockResolvedValue({ state: 'administrator_disabled', accounts: [], last_checked_at: null, last_success_at: null })
    mocks.listModelGroups.mockResolvedValue([])
    mocks.listAuditModels.mockResolvedValue([
      { label: 'OpenAI', value: 'openai', models: [{ label: 'GPT-4o', value: 'gpt-4o', description: 'chat' }] },
      { label: 'Anthropic', value: 'anthropic', models: [{ label: 'Claude Sonnet 4', value: 'claude-sonnet-4', description: 'messages' }] },
    ])
    mocks.listJobs.mockResolvedValue([{ ...failedJob }])
    mocks.getSummary.mockResolvedValue({ active_upload_jobs: 3, cleanup_pending: 0, cleanup_completed: 8 })
    mocks.listUnmatchedRouting.mockResolvedValue({ unmatched_models: { 'gpt-new': 4, 'claude-new': 2 } })
    mocks.retryUnmatchedRouting.mockResolvedValue({
      routed: 3,
      paused: 1,
      unmatched_models: { 'gpt-new': 1 },
    })
    mocks.setAccountEnabled.mockResolvedValue({ id: 7, enabled: false })
    mocks.setAccountRemoteRoot.mockImplementation(async (_id, remoteRoot) => ({ ...account, remote_root: remoteRoot }))
    mocks.retryJob.mockResolvedValue({
      disposition: 'job_requeued',
      job: { ...failedJob, status: 'ready' },
    })
    mocks.createModelGroup.mockImplementation(async (input) => ({
      id: 9,
      ...input,
      created_at: '2026-08-16T00:00:00Z',
      updated_at: '2026-08-16T00:00:00Z',
    }))
    mocks.updateModelGroup.mockImplementation(async (id, input) => ({
      id,
      ...input,
      created_at: '2026-08-16T00:00:00Z',
      updated_at: '2026-08-16T00:00:00Z',
    }))
    vi.spyOn(window, 'confirm').mockReturnValue(true)
    vi.spyOn(window, 'open').mockReturnValue(window)
  })

  it('opens the desktop OOB authorization page for scanning and code copy', async () => {
    mocks.beginAuthorization.mockResolvedValue({
      session_id: 1,
      state: 'state-1',
      url: 'https://openapi.baidu.com/oauth/2.0/authorize?qrcode=1',
      expires_at: '2099-08-15T00:10:00Z',
    })
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-header-authorize"]').trigger('click')
    await flushPromises()

    expect(mocks.beginAuthorization).toHaveBeenCalledWith(0)
    expect(window.open).toHaveBeenCalledWith(
      'https://openapi.baidu.com/oauth/2.0/authorize?qrcode=1',
      '_blank',
      'noopener,noreferrer',
    )
    const authLink = wrapper.get('[data-test="baidu-open-auth-page"]')
    expect(authLink.attributes('href')).toBe('https://openapi.baidu.com/oauth/2.0/authorize?qrcode=1')
    expect(authLink.attributes('target')).toBe('_blank')
    expect(wrapper.find('canvas').exists()).toBe(false)
    expect(wrapper.get('.auth-copy').text()).toContain('桌面')
  })

  it('asks for confirmation before disabling an account and explains that its queue will pause', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="account-toggle"]').trigger('click')
    await flushPromises()

    expect(window.confirm).toHaveBeenCalledWith(expect.stringContaining('暂停'))
    expect(mocks.setAccountEnabled).toHaveBeenCalledWith(7, false)
  })

  it('shows used, remaining, and total netdisk space for each account', async () => {
    const wrapper = mountView()
    await flushPromises()

    const quota = wrapper.get('.account-quota').text()
    expect(quota).toContain('已使用')
    expect(quota).toContain('128 B')
    expect(quota).toContain('剩余')
    expect(quota).toContain('896 B')
    expect(quota).toContain('总空间')
    expect(quota).toContain('1.0 KB')
  })

  it('opens and saves an account remote root in its own dialog', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-edit-account-root-7"]').trigger('click')
    expect(wrapper.get('[data-test="baidu-account-root"]').element.value).toBe('/apps/sub2api')
    await wrapper.get('[data-test="baidu-account-root"]').setValue('/apps/archive')
    expect(wrapper.get('[data-test="baidu-account-root-preview"]').text()).toContain('/apps/archive/YYYY-MM-DD')
    await wrapper.get('[data-test="baidu-save-account-root"]').trigger('click')
    await flushPromises()

    expect(mocks.setAccountRemoteRoot).toHaveBeenCalledWith(7, '/apps/archive')
    expect(wrapper.get('.account-root').text()).toContain('/apps/archive')
    expect(mocks.showSuccess).toHaveBeenCalledWith('上传根目录已保存')
  })

  it('shows a retry command for failed jobs and refreshes the queue after retrying', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="retry-job-42"]').trigger('click')
    await flushPromises()

    expect(mocks.retryJob).toHaveBeenCalledWith(42)
    expect(mocks.listJobs).toHaveBeenCalledTimes(2)
    expect(mocks.showSuccess).toHaveBeenCalledWith('任务已重新进入上传队列')
  })

  it('explains that a retired legacy job will be replanned instead of claiming it entered the upload queue', async () => {
    mocks.retryJob.mockResolvedValue({
      disposition: 'requeued_for_replanning',
      retired_job_id: 42,
      requeued_item_ids: [11],
    })
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="retry-job-42"]').trigger('click')
    await flushPromises()

    expect(mocks.showSuccess).toHaveBeenCalledWith('已移除旧任务，文件将重新规划上传')
    expect(mocks.showSuccess).not.toHaveBeenCalledWith('任务已重新进入上传队列')
    expect(mocks.listJobs).toHaveBeenCalledTimes(2)
  })

  it('separates completed upload status from pending source cleanup', async () => {
    mocks.listJobs.mockResolvedValue([{
      ...failedJob,
      status: 'completed',
      last_error: '',
      cleanup_status: 'pending',
      cleanup_attempts: 2,
      cleanup_last_error: '删除源索引失败',
    }])
    mocks.getSummary.mockResolvedValue({ active_upload_jobs: 3, cleanup_pending: 37, cleanup_completed: 91 })

    const wrapper = mountView()
    await flushPromises()

    expect(mocks.getSummary).toHaveBeenCalledOnce()
    expect(wrapper.get('[data-test="cleanup-pending-count"]').text()).toBe('37')
    expect(wrapper.get('[data-test="job-upload-status-42"]').text()).toContain('已上传')
    expect(wrapper.get('[data-test="job-cleanup-status-42"]').text()).toContain('待清理')
    expect(wrapper.get('[data-test="job-cleanup-error-42"]').text()).toContain('删除源索引失败')
    expect(wrapper.find('[data-test="retry-job-42"]').exists()).toBe(false)
  })

  it('uses the complete grouped model catalog instead of a model textarea', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-add-model-group"]').trigger('click')

    expect(mocks.listAuditModels).toHaveBeenCalledOnce()
    expect(wrapper.get('[data-test="baidu-model-picker"]').exists()).toBe(true)
    expect(wrapper.find('[data-test="baidu-group-models-textarea"]').exists()).toBe(false)
  })

  it('saves the exact models selected from the grouped catalog', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-add-model-group"]').trigger('click')
    await wrapper.get('[data-test="baidu-group-name"]').setValue('Claude 主盘')
    await wrapper.get('[data-test="baidu-select-model"]').trigger('click')
    await wrapper.get('[data-test="baidu-save-model-group"]').trigger('click')
    await flushPromises()

    expect(mocks.createModelGroup).toHaveBeenCalledWith(expect.objectContaining({
      name: 'Claude 主盘',
      account_id: 7,
      models: ['claude-sonnet-4'],
    }))
  })

  it('refreshes unmatched counts after an ordinary successful group save', async () => {
    mocks.listUnmatchedRouting
      .mockResolvedValueOnce({ unmatched_models: { 'claude-sonnet-4': 6 } })
      .mockResolvedValueOnce({ unmatched_models: { 'claude-sonnet-4': 2 } })
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-add-model-group"]').trigger('click')
    await wrapper.get('[data-test="baidu-group-name"]').setValue('Claude 主盘')
    await wrapper.get('[data-test="baidu-select-model"]').trigger('click')
    await wrapper.get('[data-test="baidu-save-model-group"]').trigger('click')
    await flushPromises()

    expect(mocks.listUnmatchedRouting).toHaveBeenCalledTimes(2)
    expect(wrapper.get('[data-test="unmatched-routing-summary"]').text()).toContain('2 条记录')
  })

  it('keeps existing models selected while editing a group', async () => {
    mocks.listModelGroups.mockResolvedValue([{
      id: 12,
      name: 'OpenAI 主盘',
      account_id: 7,
      remote_dir: 'models/openai',
      enabled: true,
      models: ['gpt-4o'],
      created_at: '2026-08-16T00:00:00Z',
      updated_at: '2026-08-16T00:00:00Z',
    }])
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="edit-model-group-12"]').trigger('click')

    expect(wrapper.get('[data-test="baidu-selected-models"]').text()).toBe('gpt-4o')
  })

  it('previews the automatic model upload path without a remote directory field', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-add-model-group"]').trigger('click')
    expect(wrapper.find('[data-test="baidu-group-remote-dir"]').exists()).toBe(false)
    expect(wrapper.get('[data-test="baidu-group-path-preview"]').text()).toContain('/apps/sub2api/YYYY-MM-DD/<model>')
    await wrapper.get('[data-test="baidu-select-model"]').trigger('click')
    expect(wrapper.get('[data-test="baidu-group-path-preview"]').text()).toContain('/apps/sub2api/YYYY-MM-DD/claude-sonnet-4')
  })

  it('does not allow saving a model group without models', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-add-model-group"]').trigger('click')
    await wrapper.get('[data-test="baidu-group-name"]').setValue('Empty')

    expect(wrapper.get('[data-test="baidu-save-model-group"]').attributes('disabled')).toBeDefined()
  })

  it('shows a compact unmatched summary and refreshes the remaining count after retrying', async () => {
    mocks.listUnmatchedRouting
      .mockResolvedValueOnce({ unmatched_models: { 'gpt-new': 4, 'claude-new': 2 } })
      .mockResolvedValueOnce({ unmatched_models: { 'gpt-new': 1 } })
    const wrapper = mountView()
    await flushPromises()

    expect(wrapper.get('[data-test="unmatched-routing-summary"]').text()).toContain('2 种模型')
    expect(wrapper.get('[data-test="unmatched-routing-summary"]').text()).toContain('6 条记录')

    await wrapper.get('[data-test="retry-unmatched-routing"]').trigger('click')
    await flushPromises()

    expect(mocks.retryUnmatchedRouting).toHaveBeenCalledWith([], 1000)
    expect(mocks.listUnmatchedRouting).toHaveBeenCalledTimes(2)
    expect(wrapper.get('[data-test="unmatched-routing-summary"]').text()).toContain('1 条记录')
  })

  it('uses the global retry contract when more than two hundred models are unmatched', async () => {
    const unmatchedModels = Object.fromEntries(Array.from({ length: 201 }, (_, index) => [`model-${index}`, 1]))
    mocks.listUnmatchedRouting.mockResolvedValue({ unmatched_models: unmatchedModels })
    const wrapper = mountView()
    await flushPromises()

    expect(wrapper.get('[data-test="unmatched-routing-summary"]').text()).toContain('201 种模型')
    await wrapper.get('[data-test="retry-unmatched-routing"]').trigger('click')
    await flushPromises()

    expect(mocks.retryUnmatchedRouting).toHaveBeenCalledWith([], 1000)
  })

  it('creates one complete upload round from the upload-task action', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('.job-actions .btn-secondary').trigger('click')
    await flushPromises()

    expect(mocks.createUploadRound).toHaveBeenCalledOnce()
    expect(mocks.showSuccess).toHaveBeenCalledWith('已建立完整上传轮次')
    expect(wrapper.get('.panel-explanation').text()).toContain('满足模型分组规则')
  })

  it('keeps a saved group, closes the editor, and reports a safe routing warning', async () => {
    mocks.createModelGroup.mockResolvedValue({
      id: 9,
      name: 'Claude 主盘',
      account_id: 7,
      remote_dir: 'models/claude',
      enabled: true,
      models: ['claude-sonnet-4'],
      routing_warning: '部分待匹配记录暂未重新路由，请稍后重试',
      created_at: '2026-08-17T00:00:00Z',
      updated_at: '2026-08-17T00:00:00Z',
    })
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-add-model-group"]').trigger('click')
    await wrapper.get('[data-test="baidu-group-name"]').setValue('Claude 主盘')
    await wrapper.get('[data-test="baidu-select-model"]').trigger('click')
    await wrapper.get('[data-test="baidu-save-model-group"]').trigger('click')
    await flushPromises()

    expect(wrapper.find('[data-test="baidu-group-name"]').exists()).toBe(false)
    expect(wrapper.text()).toContain('Claude 主盘')
    expect(mocks.showSuccess).toHaveBeenCalledWith('模型分组已保存；部分待匹配记录暂未重新路由，请稍后重试')
    expect(mocks.createModelGroup).toHaveBeenCalledOnce()
  })

  it('shows distinct job, summary, and unmatched loading failures instead of empty success states', async () => {
    mocks.listJobs.mockRejectedValue(new Error('jobs unavailable'))
    mocks.getSummary.mockRejectedValue(new Error('summary unavailable'))
    mocks.listUnmatchedRouting.mockRejectedValue(new Error('routing unavailable'))

    const wrapper = mountView()
    await flushPromises()

    expect(wrapper.get('[data-test="jobs-load-error"]').text()).toContain('上传任务加载失败')
    expect(wrapper.get('[data-test="summary-load-error"]').text()).toContain('任务汇总加载失败')
    expect(wrapper.get('[data-test="unmatched-load-error"]').text()).toContain('待匹配模型加载失败')
    expect(wrapper.get('[data-test="active-jobs-count"]').text()).toBe('--')
    expect(wrapper.get('[data-test="cleanup-pending-count"]').text()).toBe('--')
  })

  it('shows the automatic upload control, resource settings, and manual full-round action', async () => {
    const wrapper = mountView()
    await flushPromises()

    expect(wrapper.get('[data-test="baidu-auto-upload-toggle"]').exists()).toBe(true)
    expect(wrapper.get('[data-test="baidu-runtime-settings"]').exists()).toBe(true)
    expect(wrapper.get('[data-test="baidu-run-upload-round"]').text()).toContain('立即执行上传')
    expect(wrapper.get('[data-test="baidu-auto-upload-toggle"]').attributes('aria-checked')).toBe('false')
  })

  it('toggles automatic upload through runtime settings and creates one complete manual round', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-auto-upload-toggle"]').trigger('click')
    await flushPromises()
    expect(mocks.updateRuntimeSettings).toHaveBeenCalledWith({ auto_upload_enabled: true })

    await wrapper.get('[data-test="baidu-run-upload-round"]').trigger('click')
    await flushPromises()
    expect(mocks.createUploadRound).toHaveBeenCalledOnce()
    expect(mocks.updateRuntimeSettings).toHaveBeenCalledTimes(1)
  })

  it('reuses an active upload round instead of creating a concurrent round', async () => {
    mocks.getActiveUploadRound.mockResolvedValue({ active: true, round: { id: 5, trigger: 'automatic', status: 'running' } })
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-run-upload-round"]').trigger('click')
    await flushPromises()

    expect(mocks.createUploadRound).not.toHaveBeenCalled()
    expect(mocks.showSuccess).toHaveBeenCalledWith('已有上传轮次正在处理')
  })

  it('clears the automation status polling timer when the page unmounts', async () => {
    const clearIntervalSpy = vi.spyOn(globalThis, 'clearInterval')
    const wrapper = mountView()
    await flushPromises()

    wrapper.unmount()

    expect(clearIntervalSpy).toHaveBeenCalledOnce()
    clearIntervalSpy.mockRestore()
  })

  it('uses one account configuration dialog and keeps secret key write-only', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-add-account"]').trigger('click')
    expect(wrapper.get('[data-test="baidu-account-config-dialog"]').exists()).toBe(true)
    expect(wrapper.get('[data-test="baidu-account-app-key"]').exists()).toBe(true)
    expect(wrapper.get('[data-test="baidu-account-secret-key"]').element.value).toBe('')
    expect(wrapper.get('[data-test="baidu-account-redirect-uri"]').exists()).toBe(true)
    expect(wrapper.get('[data-test="baidu-account-type-mode"]').exists()).toBe(true)
    expect(wrapper.get('[data-test="baidu-account-part-size"]').exists()).toBe(true)
    expect(wrapper.get('[data-test="baidu-account-concurrency"]').exists()).toBe(true)
    expect(wrapper.get('[data-test="baidu-account-remote-root"]').exists()).toBe(true)
  })

  it('saves a new account before authorization and does not start OAuth automatically', async () => {
    const wrapper = mountView()
    await flushPromises()

    await wrapper.get('[data-test="baidu-add-account"]').trigger('click')
    await wrapper.get('[data-test="baidu-account-name"]').setValue('新账号')
    await wrapper.get('[data-test="baidu-account-app-key"]').setValue('app-key')
    await wrapper.get('[data-test="baidu-account-secret-key"]').setValue('secret-key')
    await wrapper.get('[data-test="baidu-save-account-config"]').trigger('click')
    await flushPromises()

    expect(mocks.createAccountConfig).toHaveBeenCalledWith(expect.objectContaining({ name: '新账号', app_key: 'app-key', secret_key: 'secret-key' }))
    expect(mocks.beginAuthorization).not.toHaveBeenCalled()
    expect(wrapper.get('[data-test="baidu-config-authorize"]').attributes('disabled')).toBeUndefined()

    mocks.beginAuthorization.mockResolvedValue({ session_id: 1, state: 'state-8', url: 'https://openapi.baidu.com/oauth/2.0/authorize', expires_at: '2099-08-15T00:10:00Z' })
    await wrapper.get('[data-test="baidu-config-authorize"]').trigger('click')
    await flushPromises()
    expect(mocks.beginAuthorization).toHaveBeenCalledWith(8)
  })

  it('shows all-account pause state and leaves single-account errors on the account row', async () => {
    mocks.getUploadStatus.mockResolvedValue({ state: 'all_accounts_unavailable', pause_reason: '所有启用账号暂时不可用', accounts: [{ account_id: 7, name: '网盘 A', available: false, reason: '授权已过期' }] })
    const wrapper = mountView()
    await flushPromises()

    expect(wrapper.get('[data-test="baidu-controller-status"]').text()).toContain('所有账号不可用')
    expect(wrapper.get('[data-test="baidu-controller-pause-reason"]').text()).toContain('所有启用账号暂时不可用')
    expect(wrapper.get('[data-test="baidu-account-health-error-7"]').text()).toContain('授权已过期')
  })
})
