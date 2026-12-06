/**
 * Admin Groups API endpoints
 * Handles API key group management for administrators
 */

import { apiClient } from '../client'
import type {
  AdminGroup,
  GroupPlatform,
  CompositeModelRoute,
  CompositeModelRouteInput,
  CompositeRoutePreviewRequest,
  CompositeRouteDecision,
  CreateGroupRequest,
  UpdateGroupRequest,
  PaginatedResponse
} from '@/types'

export interface LiveCapability {
  supported: boolean
  reason?: string
}

/**
 * List all groups with pagination
 * @param page - Page number (default: 1)
 * @param pageSize - Items per page (default: 20)
 * @param filters - Optional filters (platform, status, is_exclusive, search)
 * @returns Paginated list of groups
 */
export async function list(
  page: number = 1,
  pageSize: number = 20,
  filters?: {
    platform?: GroupPlatform
    status?: 'active' | 'inactive'
    is_exclusive?: boolean
    search?: string
    sort_by?: string
    sort_order?: 'asc' | 'desc'
  },
  options?: {
    signal?: AbortSignal
  }
): Promise<PaginatedResponse<AdminGroup>> {
  const { data } = await apiClient.get<PaginatedResponse<AdminGroup>>('/admin/groups', {
    params: {
      page,
      page_size: pageSize,
      ...filters
    },
    signal: options?.signal
  })
  return data
}

/**
 * Get all active groups (without pagination)
 * @param platform - Optional platform filter
 * @returns List of all active groups
 */
export async function getAll(platform?: GroupPlatform): Promise<AdminGroup[]> {
  const { data } = await apiClient.get<AdminGroup[]>('/admin/groups/all', {
    params: platform ? { platform } : undefined
  })
  return data
}

/**
 * Get ALL groups including disabled ones — used by the API Key group filter so
 * that admins can filter users whose keys are still bound to a now-disabled group.
 */
export async function getAllIncludingInactive(): Promise<AdminGroup[]> {
  const { data } = await apiClient.get<AdminGroup[]>('/admin/groups/all', {
    params: { include_inactive: true }
  })
  return data
}

/**
 * Get active groups by platform
 * @param platform - Platform to filter by
 * @returns List of groups for the specified platform
 */
export async function getByPlatform(platform: GroupPlatform): Promise<AdminGroup[]> {
  return getAll(platform)
}

/** 获取当前 Sub2API 服务端的 Live 运行环境能力。 */
export async function getLiveCapability(): Promise<LiveCapability> {
  const { data } = await apiClient.get<LiveCapability>('/admin/groups/live-capability')
  return data
}

/**
 * Get group by ID
 * @param id - Group ID
 * @returns Group details
 */
export async function getById(id: number): Promise<AdminGroup> {
  const { data } = await apiClient.get<AdminGroup>(`/admin/groups/${id}`)
  return data
}

/**
 * Get candidate models for the group model allowlist.
 * id=0 returns platform default models for create flow.
 */
export async function getModelAllowlistCandidates(
  id: number,
  platform?: GroupPlatform
): Promise<string[]> {
  const { data } = await apiClient.get<{ models: string[] }>(
    `/admin/groups/${id}/model-allowlist-candidates`,
    {
      params: platform ? { platform } : undefined
    }
  )
  return data.models || []
}

/**
 * Create new group
 * @param groupData - Group data
 * @returns Created group
 */
export async function create(groupData: CreateGroupRequest): Promise<AdminGroup> {
  const { data } = await apiClient.post<AdminGroup>('/admin/groups', groupData)
  return data
}

/**
 * Duplicate a group on the server so configuration that is not present in the
 * list response is preserved. Keep the operation key after ambiguous failures
 * so a retry replays the original operation instead of creating another group.
 */
const duplicateOperationKeys = new Map<string, string>()

interface DuplicateOperationScope {
  adminID: string
  key: string
}

function getCurrentAdminID(): string | null {
  try {
    const rawUser = globalThis.localStorage?.getItem('auth_user')
    if (!rawUser) return null

    const user: unknown = JSON.parse(rawUser)
    if (typeof user !== 'object' || user === null) return null

    const id = (user as { id?: unknown }).id
    if (typeof id !== 'number' || !Number.isSafeInteger(id) || id <= 0) return null
    return String(id)
  } catch {
    return null
  }
}

function duplicateOperationScope(id: number): DuplicateOperationScope | null {
  const adminID = getCurrentAdminID()
  if (!adminID) return null

  return {
    adminID,
    key: `sub2api:admin:group-duplicate:${adminID}:${id}`
  }
}

function getStoredDuplicateOperationKey(storageKey: string): string | null {
  try {
    return globalThis.sessionStorage?.getItem(storageKey) ?? null
  } catch {
    return null
  }
}

function storeDuplicateOperationKey(storageKey: string, key: string | null): void {
  try {
    if (key) globalThis.sessionStorage?.setItem(storageKey, key)
    else globalThis.sessionStorage?.removeItem(storageKey)
  } catch {
    // In-memory retry protection still works when browser storage is unavailable.
  }
}

export async function duplicate(id: number): Promise<AdminGroup> {
  const scope = duplicateOperationScope(id)
  let idempotencyKey = scope
    ? duplicateOperationKeys.get(scope.key) ?? getStoredDuplicateOperationKey(scope.key)
    : null
  if (!idempotencyKey) {
    const requestID = globalThis.crypto?.randomUUID?.() ?? `${Date.now()}-${Math.random().toString(36).slice(2)}`
    idempotencyKey = `group-duplicate-${scope?.adminID ?? 'unknown-admin'}-${id}-${requestID}`
  }
  if (scope) {
    duplicateOperationKeys.set(scope.key, idempotencyKey)
    storeDuplicateOperationKey(scope.key, idempotencyKey)
  }

  const { data } = await apiClient.post<AdminGroup>(`/admin/groups/${id}/duplicate`, undefined, {
    headers: { 'Idempotency-Key': idempotencyKey }
  })

  if (scope) {
    duplicateOperationKeys.delete(scope.key)
    storeDuplicateOperationKey(scope.key, null)
  }
  return data
}

/**
 * Update group
 * @param id - Group ID
 * @param updates - Fields to update
 * @returns Updated group
 */
export async function update(id: number, updates: UpdateGroupRequest): Promise<AdminGroup> {
  const { data } = await apiClient.put<AdminGroup>(`/admin/groups/${id}`, updates)
  return data
}

/**
 * Delete group
 * @param id - Group ID
 * @returns Success confirmation
 */
export async function deleteGroup(id: number): Promise<{ message: string }> {
  const { data } = await apiClient.delete<{ message: string }>(`/admin/groups/${id}`)
  return data
}

/**
 * Toggle group status
 * @param id - Group ID
 * @param status - New status
 * @returns Updated group
 */
export async function toggleStatus(id: number, status: 'active' | 'inactive'): Promise<AdminGroup> {
  return update(id, { status })
}

/**
 * Get group statistics
 * @param id - Group ID
 * @returns Group usage statistics
 */
export async function getStats(id: number): Promise<{
  total_api_keys: number
  active_api_keys: number
  total_requests: number
  total_cost: number
}> {
  const { data } = await apiClient.get<{
    total_api_keys: number
    active_api_keys: number
    total_requests: number
    total_cost: number
  }>(`/admin/groups/${id}/stats`)
  return data
}

/**
 * Get API keys in a group
 * @param id - Group ID
 * @param page - Page number
 * @param pageSize - Items per page
 * @returns Paginated list of API keys in the group
 */
export async function getGroupApiKeys(
  id: number,
  page: number = 1,
  pageSize: number = 20
): Promise<PaginatedResponse<any>> {
  const { data } = await apiClient.get<PaginatedResponse<any>>(`/admin/groups/${id}/api-keys`, {
    params: { page, page_size: pageSize }
  })
  return data
}

export async function listCompositeRoutes(id: number): Promise<CompositeModelRoute[]> {
  const { data } = await apiClient.get<CompositeModelRoute[]>(`/admin/groups/${id}/composite-routes`)
  return data
}

export async function createCompositeRoute(
  id: number,
  route: CompositeModelRouteInput
): Promise<CompositeModelRoute> {
  const { data } = await apiClient.post<CompositeModelRoute>(
    `/admin/groups/${id}/composite-routes`,
    route
  )
  return data
}

export async function updateCompositeRoute(
  id: number,
  routeId: number,
  route: CompositeModelRouteInput
): Promise<CompositeModelRoute> {
  const { data } = await apiClient.put<CompositeModelRoute>(
    `/admin/groups/${id}/composite-routes/${routeId}`,
    route
  )
  return data
}

export async function deleteCompositeRoute(
  id: number,
  routeId: number
): Promise<{ message: string }> {
  const { data } = await apiClient.delete<{ message: string }>(
    `/admin/groups/${id}/composite-routes/${routeId}`
  )
  return data
}

export async function previewCompositeRoute(
  id: number,
  request: CompositeRoutePreviewRequest
): Promise<CompositeRouteDecision> {
  const { data } = await apiClient.post<CompositeRouteDecision>(
    `/admin/groups/${id}/composite-routes/preview`,
    request
  )
  return data
}

/**
 * Rate multiplier entry for a user in a group
 */
export interface GroupRateMultiplierEntry {
  user_id: number
  user_name: string
  user_email: string
  user_notes: string
  user_status: string
  rate_multiplier?: number | null
  rpm_override?: number | null
}

/**
 * Get rate multipliers for users in a group
 * @param id - Group ID
 * @returns List of user rate multiplier entries
 */
export async function getGroupRateMultipliers(id: number): Promise<GroupRateMultiplierEntry[]> {
  const { data } = await apiClient.get<GroupRateMultiplierEntry[]>(
    `/admin/groups/${id}/rate-multipliers`
  )
  return data
}

/**
 * Update group sort orders
 * @param updates - Array of { id, sort_order } objects
 * @returns Success confirmation
 */
export async function updateSortOrder(
  updates: Array<{ id: number; sort_order: number }>
): Promise<{ message: string }> {
  const { data } = await apiClient.put<{ message: string }>('/admin/groups/sort-order', {
    updates
  })
  return data
}

/**
 * Clear all rate multipliers for a group
 * @param id - Group ID
 * @returns Success confirmation
 */
export async function clearGroupRateMultipliers(id: number): Promise<{ message: string }> {
  const { data } = await apiClient.delete<{ message: string }>(`/admin/groups/${id}/rate-multipliers`)
  return data
}

/**
 * Batch set rate multipliers for users in a group
 * Only touches rate_multiplier column; preserves rpm_override on existing rows.
 */
export async function batchSetGroupRateMultipliers(
  id: number,
  entries: Array<{ user_id: number; rate_multiplier: number }>
): Promise<{ message: string }> {
  const { data } = await apiClient.put<{ message: string }>(
    `/admin/groups/${id}/rate-multipliers`,
    { entries }
  )
  return data
}

/**
 * RPM override entry for a user in a group
 */
export interface GroupRPMOverrideEntry {
  user_id: number
  user_name: string
  user_email: string
  user_notes: string
  user_status: string
  rpm_override: number
}

/**
 * Get RPM overrides for users in a group (subset of rate-multipliers endpoint).
 */
export async function getGroupRPMOverrides(id: number): Promise<GroupRPMOverrideEntry[]> {
  const { data } = await apiClient.get<GroupRateMultiplierEntry[]>(
    `/admin/groups/${id}/rate-multipliers`
  )
  return data
    .filter(e => e.rpm_override != null)
    .map(e => ({
      user_id: e.user_id,
      user_name: e.user_name,
      user_email: e.user_email,
      user_notes: e.user_notes,
      user_status: e.user_status,
      rpm_override: e.rpm_override as number
    }))
}

/**
 * Batch set RPM overrides for users in a group.
 * Only touches rpm_override column; preserves rate_multiplier on existing rows.
 */
export async function batchSetGroupRPMOverrides(
  id: number,
  entries: Array<{ user_id: number; rpm_override: number }>
): Promise<{ message: string }> {
  const { data } = await apiClient.put<{ message: string }>(
    `/admin/groups/${id}/rpm-overrides`,
    { entries }
  )
  return data
}

/**
 * Clear all RPM overrides for a group (preserves rate_multiplier).
 */
export async function clearGroupRPMOverrides(id: number): Promise<{ message: string }> {
  const { data } = await apiClient.delete<{ message: string }>(`/admin/groups/${id}/rpm-overrides`)
  return data
}

/**
 * Get usage summary (today + yesterday + cumulative cost) for all groups
 * @returns Array of group usage summaries
 */
export interface GroupUsageSummary {
  group_id: number
  today_cost: number
  yesterday_cost: number
  total_cost: number
  source_today_cost: number
  source_total_cost: number
}

export async function getUsageSummary(timezone?: string): Promise<GroupUsageSummary[]> {
  const { data } = timezone
    ? await apiClient.get<GroupUsageSummary[]>('/admin/groups/usage-summary', {
        params: { timezone },
      })
    : await apiClient.get<GroupUsageSummary[]>('/admin/groups/usage-summary')
  return data
}

export interface GroupAutoTransferStandby {
  group_id: number
  group_name: string
  enabled: boolean
  total_account_count: number
  schedulable_account_count: number
  needs_replenishment: boolean
  is_bound: boolean
  bound_use_group_id?: number
}

export interface GroupAutoTransferConfig {
  use_group_id: number
  archive_group_id?: number | null
  enabled: boolean
  standby_groups: GroupAutoTransferStandby[]
  end_conditions: GroupAutoTransferEndCondition[]
  tie_window_seconds: number
}

export type GroupAutoTransferEndCondition =
  | 'all_rate_limited'
  | 'all_overloaded'
  | 'all_temp_cooling'
  | 'all_disabled_or_expired'
  | 'all_unschedulable'

export interface GroupAutoTransferUpdatePayload {
  enabled: boolean
  standby_group_ids: number[]
  archive_group_id?: number | null
  end_conditions?: GroupAutoTransferEndCondition[]
  tie_window_seconds?: number
}

export interface GroupAutoTransferHistoryItem {
  id: number
  source_group_id: number
  target_group_id: number
  trigger_request_id?: string
  trigger_reason: string
  account_count: number
  created_at: string
}

export interface GroupAutoTransferOperationWindow {
  date: string
  timezone: string
  start_at: string
  end_at: string
}

export interface GroupAutoTransferOperationDailyMetrics {
  request_count: number
  total_tokens: number
  actual_cost: number
  transfer_count: number
  transferred_account_count: number
}

export interface GroupAutoTransferOperationBatchSummary {
  id: number
  source_group_id: number
  source_group_name: string
  target_group_id: number
  target_group_name: string
  started_at: string
  ended_at?: string | null
  lifecycle_status: 'active' | 'ended' | 'superseded' | string
  end_reason?: string | null
  account_count: number
  lifetime_seconds: number
  request_count: number
  total_tokens: number
  actual_cost: number
}

export interface GroupAutoTransferOperationEndReasonCount {
  reason: string
  count: number
}

export interface GroupAutoTransferOperationSourceStats {
  source_group_id: number
  source_group_name: string
  batch_count: number
  transferred_account_count: number
  request_count: number
  total_tokens: number
  actual_cost: number
  avg_accounts_per_batch: number
  avg_lifetime_seconds: number
  min_lifetime_seconds: number
  max_lifetime_seconds: number
  active_batch_count: number
  avg_requests_per_account: number
  avg_tokens_per_account: number
  avg_cost_per_account: number
  end_reasons: GroupAutoTransferOperationEndReasonCount[]
}

export interface GroupAutoTransferOperationsOverview {
  window: GroupAutoTransferOperationWindow
  config?: GroupAutoTransferConfig
  daily: GroupAutoTransferOperationDailyMetrics
  current_batch?: GroupAutoTransferOperationBatchSummary | null
  source_stats: GroupAutoTransferOperationSourceStats[]
}

export interface GroupAutoTransferOperationBatchAccount {
  account_id: number
  account_name: string
  source_group_id: number
  source_priority: number
  target_priority: number
  current_group_id?: number | null
  current_status: string
  schedulable: boolean
  request_count: number
  total_tokens: number
  actual_cost: number
}

export interface GroupAutoTransferOperationBatchDetail {
  batch: GroupAutoTransferOperationBatchSummary
  accounts: GroupAutoTransferOperationBatchAccount[]
  window: GroupAutoTransferOperationWindow
}

export interface GroupAutoTransferOperationQuery {
  date?: string
  timezone?: string
  sourceGroupID?: number | null
}

export interface GroupAutoTransferBatchesQuery extends GroupAutoTransferOperationQuery {
  page?: number
  pageSize?: number
}

const DEFAULT_AUTO_TRANSFER_TIE_WINDOW_SECONDS = 86400

function normalizeAutoTransferConfig(
  config: GroupAutoTransferConfig | null | undefined
): GroupAutoTransferConfig {
  return {
    use_group_id: config?.use_group_id ?? 0,
    archive_group_id: config?.archive_group_id ?? null,
    enabled: config?.enabled ?? false,
    standby_groups: Array.isArray(config?.standby_groups) ? config.standby_groups : [],
    end_conditions: Array.isArray(config?.end_conditions) ? config.end_conditions : [],
    tie_window_seconds:
      typeof config?.tie_window_seconds === 'number' && Number.isFinite(config.tie_window_seconds)
        ? config.tie_window_seconds
        : DEFAULT_AUTO_TRANSFER_TIE_WINDOW_SECONDS,
  }
}

export async function getAutoTransferConfig(id: number): Promise<GroupAutoTransferConfig> {
  const { data } = await apiClient.get<GroupAutoTransferConfig>(`/admin/groups/${id}/auto-transfer`)
  return normalizeAutoTransferConfig(data)
}

export async function updateAutoTransferConfig(
  id: number,
  payload: GroupAutoTransferUpdatePayload
): Promise<GroupAutoTransferConfig> {
  const { data } = await apiClient.put<GroupAutoTransferConfig>(
    `/admin/groups/${id}/auto-transfer`,
    payload
  )
  return normalizeAutoTransferConfig(data)
}

export async function getAutoTransferHistory(
  id: number,
  page = 1,
  pageSize = 20
): Promise<PaginatedResponse<GroupAutoTransferHistoryItem>> {
  const { data } = await apiClient.get<PaginatedResponse<GroupAutoTransferHistoryItem>>(
    `/admin/groups/${id}/auto-transfer/history`,
    { params: { page, page_size: pageSize } }
  )
  return data
}

function autoTransferOperationParams(query: GroupAutoTransferOperationQuery = {}) {
  return {
    ...(query.date ? { date: query.date } : {}),
    ...(query.timezone ? { timezone: query.timezone } : {}),
    ...(query.sourceGroupID ? { source_group_id: query.sourceGroupID } : {}),
  }
}

export async function getAutoTransferOverview(
  id: number,
  query: GroupAutoTransferOperationQuery = {}
): Promise<GroupAutoTransferOperationsOverview> {
  const { data } = await apiClient.get<GroupAutoTransferOperationsOverview>(
    `/admin/groups/${id}/auto-transfer/overview`,
    { params: autoTransferOperationParams(query) }
  )
  if (data.config) {
    data.config = normalizeAutoTransferConfig(data.config)
  }
  data.source_stats = Array.isArray(data.source_stats) ? data.source_stats : []
  for (const stat of data.source_stats) {
    stat.end_reasons = Array.isArray(stat.end_reasons) ? stat.end_reasons : []
  }
  return data
}

export async function getAutoTransferBatches(
  id: number,
  query: GroupAutoTransferBatchesQuery = {}
): Promise<PaginatedResponse<GroupAutoTransferOperationBatchSummary>> {
  const { data } = await apiClient.get<PaginatedResponse<GroupAutoTransferOperationBatchSummary>>(
    `/admin/groups/${id}/auto-transfer/batches`,
    {
      params: {
        ...autoTransferOperationParams(query),
        ...(query.page ? { page: query.page } : {}),
        ...(query.pageSize ? { page_size: query.pageSize } : {}),
      },
    }
  )
  return data
}

export async function getAutoTransferBatchDetail(
  id: number,
  batchID: number,
  query: GroupAutoTransferOperationQuery = {}
): Promise<GroupAutoTransferOperationBatchDetail> {
  const { data } = await apiClient.get<GroupAutoTransferOperationBatchDetail>(
    `/admin/groups/${id}/auto-transfer/batches/${batchID}`,
    { params: autoTransferOperationParams(query) }
  )
  return data
}

/**
 * Get capacity summary (concurrency/sessions/RPM) for all active groups
 */
export async function getCapacitySummary(): Promise<
  { group_id: number; concurrency_used: number; concurrency_max: number; sessions_used: number; sessions_max: number; rpm_used: number; rpm_max: number }[]
> {
  const { data } = await apiClient.get<
    { group_id: number; concurrency_used: number; concurrency_max: number; sessions_used: number; sessions_max: number; rpm_used: number; rpm_max: number }[]
  >('/admin/groups/capacity-summary')
  return data
}

export const groupsAPI = {
  list,
  getAll,
  getByPlatform,
  getAllIncludingInactive,
  getLiveCapability,
  getById,
  getModelAllowlistCandidates,
  create,
  duplicate,
  update,
  delete: deleteGroup,
  toggleStatus,
  getStats,
  getGroupApiKeys,
  listCompositeRoutes,
  createCompositeRoute,
  updateCompositeRoute,
  deleteCompositeRoute,
  previewCompositeRoute,
  getGroupRateMultipliers,
  clearGroupRateMultipliers,
  batchSetGroupRateMultipliers,
  getGroupRPMOverrides,
  clearGroupRPMOverrides,
  batchSetGroupRPMOverrides,
  updateSortOrder,
  getUsageSummary,
  getAutoTransferConfig,
  updateAutoTransferConfig,
  getAutoTransferHistory,
  getAutoTransferOverview,
  getAutoTransferBatches,
  getAutoTransferBatchDetail,
  getCapacitySummary
}

export default groupsAPI
