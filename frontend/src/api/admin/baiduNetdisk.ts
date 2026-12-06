import { apiClient } from '../client'

const basePath = '/admin/baidu-netdisk'

export type BaiduNetdiskAuthStatus = 'unauthorized' | 'authorized' | 'reauth_required' | 'error'
export type BaiduUploadJobStatus = 'pending' | 'packaging' | 'ready' | 'uploading' | 'completed' | 'paused' | 'failed'
export type BaiduNetdiskCleanupStatus = 'waiting' | 'pending' | 'completed'

export interface BaiduNetdiskAccount {
  id: number
  name: string
  uid: string
  secret_key_configured?: boolean
  redirect_uri?: string
  account_type_mode?: 'auto' | 'manual'
  configured_account_type?: string
  detected_account_type?: string
  upload_concurrency?: number
  part_size_bytes?: number
  version?: number
  enabled: boolean
  status: BaiduNetdiskAuthStatus
  token_expires_at?: string | null
  last_error?: string
  quota_total?: number
  quota_used?: number
  quota_remaining?: number
  remote_root?: string
  created_at: string
  updated_at: string
}

export interface BaiduNetdiskAccountConfigInput {
  name: string
  app_key: string
  secret_key?: string
  redirect_uri: string
  account_type_mode?: 'auto' | 'manual'
  configured_account_type?: string
  remote_root?: string
  upload_concurrency?: number
  part_size_bytes?: number
  version?: number
}

export interface BaiduNetdiskRuntimeSettings {
  auto_upload_enabled: boolean
  compression_concurrency: number
  upload_buffer_budget_bytes: number
  local_archive_max_bytes: number
  check_interval_seconds: number
}

export interface BaiduNetdiskRuntimeSettingsUpdate {
  auto_upload_enabled?: boolean
  compression_concurrency?: number
  upload_buffer_budget_bytes?: number
  local_archive_max_bytes?: number
}

export type BaiduNetdiskUploadRoundTrigger = 'manual' | 'automatic'
export type BaiduNetdiskUploadRoundStatus = 'pending' | 'scanning' | 'running' | 'completed' | 'paused' | 'failed'

export interface BaiduNetdiskUploadRound {
  id: number
  trigger: BaiduNetdiskUploadRoundTrigger
  status: BaiduNetdiskUploadRoundStatus
  max_audit_file_id?: number
  scanned_count?: number
  queued_count?: number
  uploaded_count?: number
  cleaned_count?: number
  error?: string
  created_at?: string
  started_at?: string | null
  finished_at?: string | null
}

export interface BaiduNetdiskUploadRoundCreateResult {
  round_id: number
  created: boolean
  round: BaiduNetdiskUploadRound
}

export interface BaiduNetdiskActiveUploadRound {
  active: boolean
  round?: BaiduNetdiskUploadRound
}

export type BaiduNetdiskUploadControllerState =
  | 'administrator_disabled'
  | 'running'
  | 'no_enabled_accounts'
  | 'all_accounts_unavailable'
  | 'baidu_unavailable'
  | 'error'

export interface BaiduNetdiskUploadAccountHealth {
  account_id: number
  name: string
  available: boolean
  reason?: string
}

export interface BaiduNetdiskUploadControllerStatus {
  state: BaiduNetdiskUploadControllerState
  pause_reason?: string
  accounts?: BaiduNetdiskUploadAccountHealth[]
  active_round_id?: number
  last_checked_at?: string | null
  last_success_at?: string | null
}

export interface BaiduNetdiskAuthorizationStart {
  session_id: number
  state: string
  url: string
  expires_at: string
}

export interface BaiduNetdiskModelGroup {
  id: number
  name: string
  account_id: number
  remote_dir: string
  enabled: boolean
  models: string[]
  created_at: string
  updated_at: string
  routing_warning?: string
}

export interface BaiduNetdiskUploadJob {
  id: number
  item_id?: number
  account_id: number
  remote_path: string
  size: number
  sha256: string
  status: BaiduUploadJobStatus
  attempts: number
  last_error?: string
  cleanup_status?: BaiduNetdiskCleanupStatus
  cleanup_attempts: number
  cleanup_last_error?: string
  cleaned_at?: string | null
  created_at: string
  updated_at: string
}

export type BaiduNetdiskUploadRetryDisposition = 'job_requeued' | 'requeued_for_replanning'

export interface BaiduNetdiskUploadJobRequeuedResult {
  disposition: 'job_requeued'
  job: BaiduNetdiskUploadJob
  retired_job_id?: never
  requeued_item_ids?: never
}

export interface BaiduNetdiskUploadReplanningResult {
  disposition: 'requeued_for_replanning'
  job?: never
  retired_job_id: number
  requeued_item_ids: number[]
}

export type BaiduNetdiskUploadRetryResult =
  | BaiduNetdiskUploadJobRequeuedResult
  | BaiduNetdiskUploadReplanningResult

export interface BaiduNetdiskUploadSummary {
  active_upload_jobs: number
  cleanup_pending: number
  cleanup_completed: number
}

export interface BaiduNetdiskUnmatchedRoutingSummary {
  unmatched_models: Record<string, number>
}

export interface BaiduNetdiskUnmatchedRoutingResult {
  routed: number
  paused: number
  unmatched_models?: Record<string, number>
  warning?: string
}

export interface BaiduNetdiskModelGroupInput {
  name: string
  account_id: number
  remote_dir?: string
  enabled?: boolean
  models: string[]
}

export async function listAccounts(): Promise<BaiduNetdiskAccount[]> {
  const { data } = await apiClient.get<BaiduNetdiskAccount[]>(`${basePath}/accounts`)
  return data
}

export async function createAccountConfig(input: BaiduNetdiskAccountConfigInput): Promise<BaiduNetdiskAccount> {
  const { data } = await apiClient.post<BaiduNetdiskAccount>(`${basePath}/accounts`, input)
  return data
}

export async function getAccountConfig(id: number): Promise<BaiduNetdiskAccount> {
  const { data } = await apiClient.get<BaiduNetdiskAccount>(`${basePath}/accounts/${id}`)
  return data
}

export async function updateAccountConfig(id: number, input: BaiduNetdiskAccountConfigInput): Promise<BaiduNetdiskAccount> {
  const { data } = await apiClient.put<BaiduNetdiskAccount>(`${basePath}/accounts/${id}`, input)
  return data
}

export async function getRuntimeSettings(): Promise<BaiduNetdiskRuntimeSettings> {
  const { data } = await apiClient.get<BaiduNetdiskRuntimeSettings>(`${basePath}/runtime-settings`)
  return data
}

export async function updateRuntimeSettings(input: BaiduNetdiskRuntimeSettingsUpdate): Promise<BaiduNetdiskRuntimeSettings> {
  const { data } = await apiClient.put<BaiduNetdiskRuntimeSettings>(`${basePath}/runtime-settings`, input)
  return data
}

export async function createUploadRound(): Promise<BaiduNetdiskUploadRoundCreateResult> {
  const { data } = await apiClient.post<BaiduNetdiskUploadRoundCreateResult>(`${basePath}/upload-rounds`)
  return data
}

export async function getActiveUploadRound(): Promise<BaiduNetdiskActiveUploadRound> {
  const { data } = await apiClient.get<BaiduNetdiskActiveUploadRound>(`${basePath}/upload-rounds/active`)
  return data
}

export async function getUploadRound(id: number): Promise<BaiduNetdiskUploadRound> {
  const { data } = await apiClient.get<BaiduNetdiskUploadRound>(`${basePath}/upload-rounds/${id}`)
  return data
}

export async function getUploadStatus(): Promise<BaiduNetdiskUploadControllerStatus> {
  const { data } = await apiClient.get<BaiduNetdiskUploadControllerStatus>(`${basePath}/upload-status`)
  return data
}

export async function beginAuthorization(accountId = 0): Promise<BaiduNetdiskAuthorizationStart> {
  const { data } = await apiClient.post<BaiduNetdiskAuthorizationStart>(`${basePath}/auth/start`, { account_id: accountId })
  return data
}

export async function completeAuthorization(state: string, code: string): Promise<BaiduNetdiskAccount> {
  const { data } = await apiClient.post<BaiduNetdiskAccount>(`${basePath}/auth/complete`, { state, code })
  return data
}

export async function setAccountEnabled(id: number, enabled: boolean): Promise<{ id: number; enabled: boolean }> {
  const { data } = await apiClient.put<{ id: number; enabled: boolean }>(`${basePath}/accounts/${id}/enabled`, { enabled })
  return data
}

export async function setAccountRemoteRoot(id: number, remoteRoot: string): Promise<BaiduNetdiskAccount> {
  const { data } = await apiClient.put<BaiduNetdiskAccount>(`${basePath}/accounts/${id}/remote-root`, { remote_root: remoteRoot })
  return data
}

export async function listModelGroups(): Promise<BaiduNetdiskModelGroup[]> {
  const { data } = await apiClient.get<BaiduNetdiskModelGroup[]>(`${basePath}/model-groups`)
  return data
}

export async function createModelGroup(input: BaiduNetdiskModelGroupInput): Promise<BaiduNetdiskModelGroup> {
  const { data } = await apiClient.post<BaiduNetdiskModelGroup>(`${basePath}/model-groups`, input)
  return data
}

export async function updateModelGroup(id: number, input: BaiduNetdiskModelGroupInput): Promise<BaiduNetdiskModelGroup> {
  const { data } = await apiClient.put<BaiduNetdiskModelGroup>(`${basePath}/model-groups/${id}`, input)
  return data
}

export async function deleteModelGroup(id: number): Promise<{ id: number }> {
  const { data } = await apiClient.delete<{ id: number }>(`${basePath}/model-groups/${id}`)
  return data
}

export async function scan(): Promise<{ allocated: number; unmatched_models: Record<string, number> }> {
  const { data } = await apiClient.post<{ allocated: number; unmatched_models: Record<string, number> }>(`${basePath}/scan`)
  return data
}

export async function listJobs(params: { account_id?: number; status?: string } = {}): Promise<BaiduNetdiskUploadJob[]> {
  const { data } = await apiClient.get<BaiduNetdiskUploadJob[]>(`${basePath}/jobs`, { params })
  return data
}

export async function getSummary(): Promise<BaiduNetdiskUploadSummary> {
  const { data } = await apiClient.get<BaiduNetdiskUploadSummary>(`${basePath}/summary`)
  return data
}

export async function listUnmatchedRouting(): Promise<BaiduNetdiskUnmatchedRoutingSummary> {
  const { data } = await apiClient.get<BaiduNetdiskUnmatchedRoutingSummary>(`${basePath}/routing/unmatched`)
  return data
}

export async function retryUnmatchedRouting(models: string[], limit = 1000): Promise<BaiduNetdiskUnmatchedRoutingResult> {
  const { data } = await apiClient.post<BaiduNetdiskUnmatchedRoutingResult>(`${basePath}/routing/retry`, { models, limit })
  return data
}

export async function retryJob(id: number): Promise<BaiduNetdiskUploadRetryResult> {
  const { data } = await apiClient.post<BaiduNetdiskUploadRetryResult>(`${basePath}/jobs/${id}/retry`)
  return data
}

export const baiduNetdiskAPI = {
  listAccounts,
  createAccountConfig,
  getAccountConfig,
  updateAccountConfig,
  getRuntimeSettings,
  updateRuntimeSettings,
  createUploadRound,
  getActiveUploadRound,
  getUploadRound,
  getUploadStatus,
  beginAuthorization,
  completeAuthorization,
  setAccountEnabled,
  setAccountRemoteRoot,
  listModelGroups,
  createModelGroup,
  updateModelGroup,
  deleteModelGroup,
  scan,
  getSummary,
  listUnmatchedRouting,
  retryUnmatchedRouting,
  listJobs,
  retryJob,
}

export default baiduNetdiskAPI
