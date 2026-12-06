import type { PaginatedResponse } from '@/types'
import { apiClient } from '../client'

const basePath = '/admin/request-audit'

export type RequestAuditExportStatus =
  | 'queued'
  | 'running'
  | 'completed'
  | 'failed'
  | 'canceled'
  | 'interrupted'

export interface RequestAuditStaticConfig {
  enabled: boolean
  failure_mode: string
  worker_count: number
  queue_size: number
  max_record_bytes: number
  stale_open_after_seconds: number
  scan_interval_seconds: number
}

export interface RequestAuditRuntimeConfig {
  version: number
  capture_enabled: boolean
  model_allowlist: string[]
  excluded_user_ids: number[]
  capture_upstream_requests: boolean
  capture_stream_events: boolean
  retention_days: number
}

export interface RequestAuditConfigResponse {
  static: RequestAuditStaticConfig
  runtime: RequestAuditRuntimeConfig
}

export interface RequestAuditMetrics {
  active_recorders: number
  queue_depth: number
  incoming_total: number
  completed_total: number
  finalized: number
  failed: number
  truncated: number
  dropped: number
  deferred: number
}

export interface RequestAuditSpoolState {
  open: number
  stale_open: number
  ready: number
  processing: number
  failed: number
  quarantine: number
  pending: number
  oldest_pending_at?: string
  oldest_pending_age_seconds: number
}

export interface RequestAuditProcessingRates {
  ready: boolean
  window_seconds: number
  incoming_per_second: number
  completion_per_second: number
  net_per_second: number
  eta_seconds?: number
}

export type RequestAuditHealthState = 'caught_up' | 'catching_up' | 'cannot_catch_up' | 'blocked'

export interface RequestAuditProcessingHealth {
  state: RequestAuditHealthState | string
  issues: string[]
}

export interface RequestAuditProcessingStatus {
  enabled: boolean
  started: boolean
  queue_depth: number
  active_recorders: number
  spool: RequestAuditMetrics
  spool_state?: RequestAuditSpoolState
  rates?: RequestAuditProcessingRates
  health?: RequestAuditProcessingHealth
  worker_count?: number
  queue_capacity?: number
  last_error?: string
  last_error_at?: string
}

export interface RequestAuditModelOption {
  label: string
  value: string
  description?: string
}

export interface RequestAuditModelGroup {
  label: string
  value: string
  models: RequestAuditModelOption[]
}

export interface RequestAuditFileFilter {
  protocol?: string
  requested_model?: string
  user_id?: number
  api_key_id?: number
  group_id?: number
  request_id?: string
  session_id?: string
  node_id?: string
  created_from?: string
  created_to?: string
}

export interface RequestAuditFileIndex {
  id: number
  request_id: string
  session_id?: string
  user_id: number
  api_key_id: number
  group_id?: number | null
  account_id?: number | null
  protocol: string
  endpoint: string
  requested_model: string
  upstream_model: string
  is_stream: boolean
  status_code: number
  complete: boolean
  completion_reason: string
  schema_version: number
  file_path: string
  file_size: number
  sha256: string
  created_at: string
  node_id: string
  node_name: string
  node_ip: string
}

export interface RequestAuditFileSummary {
  count: number
  bytes: number
}

export interface RequestAuditTreeEntry {
  protocol: string
  model: string
  date: string
  count: number
  bytes: number
}

export interface RequestAuditNodeSummary {
  node_id: string
  node_name: string
  node_ip: string
  count: number
  bytes: number
}

export interface RequestAuditRecord {
  schema_version: number
  derivation_version?: number
  request_id: string
  session_id?: string
  created_at: string
  node_id?: string
  node_name?: string
  node_ip?: string
  identity: {
    user_id: number
    api_key_id: number
    group_id?: number
  }
  route: {
    protocol: string
    endpoint: string
    requested_model: string
    upstream_model?: string
    is_stream: boolean
  }
  request: Record<string, unknown>
  response: Record<string, unknown>
  usage: Record<string, unknown>
  runtime: Record<string, unknown>
}

export interface RequestAuditFileDetail {
  index: RequestAuditFileIndex
  record: RequestAuditRecord
}

export interface RequestAuditDeleteResult {
  deleted_indexes: number
  deleted_files: number
  warnings?: string[]
}

export interface RequestAuditReindexResult {
  scanned: number
  indexed: number
  skipped: number
  skipped_existing: number
  mismatched: number
}

export interface RequestAuditExportTask {
  id: number
  status: RequestAuditExportStatus
  attempt: number
  filter: RequestAuditFileFilter
  filter_snapshot?: unknown
  max_file_id: number
  next_file_id: number
  target_bytes: number
  total_files: number
  processed_files: number
  total_bytes: number
  processed_bytes: number
  chunk_count: number
  error_message?: string
  created_at: string
  updated_at: string
  started_at?: string | null
  finished_at?: string | null
}

export interface RequestAuditCreateExportRequest {
  filter: RequestAuditFileFilter
  target_bytes?: number
}

export interface RequestAuditExportChunk {
  id: number
  export_id: number
  job_id?: number
  chunk_no: number
  status: string
  file_path: string
  manifest_path?: string
  file_size: number
  file_count: number
  record_count?: number
  sha256: string
  created_at: string
}

export interface RequestAuditFileQuery extends RequestAuditFileFilter {
  page?: number
  page_size?: number
}

export interface RequestAuditDeleteByFilterOptions {
  all?: boolean
}

type RequestAuditFilterValue = string | number | undefined

function filterParams(filter: RequestAuditFileFilter = {}): Record<string, RequestAuditFilterValue> {
  const params: Record<string, RequestAuditFilterValue> = {}
  if (filter.protocol) params.protocol = filter.protocol
  // The list endpoints call this query parameter `model`; export JSON keeps
  // the domain field name `requested_model`.
  if (filter.requested_model) params.model = filter.requested_model
  if (filter.user_id !== undefined) params.user_id = filter.user_id
  if (filter.api_key_id !== undefined) params.api_key_id = filter.api_key_id
  if (filter.group_id !== undefined) params.group_id = filter.group_id
  if (filter.request_id) params.request_id = filter.request_id
  if (filter.session_id) params.session_id = filter.session_id
  if (filter.node_id) params.node_id = filter.node_id
  if (filter.created_from) params.created_from = filter.created_from
  if (filter.created_to) params.created_to = filter.created_to
  return params
}

export async function getConfig(): Promise<RequestAuditConfigResponse> {
  const { data } = await apiClient.get<RequestAuditConfigResponse>(`${basePath}/config`)
  return data
}

export async function updateConfig(config: RequestAuditRuntimeConfig): Promise<RequestAuditRuntimeConfig> {
  const { data } = await apiClient.put<RequestAuditRuntimeConfig>(`${basePath}/config`, config)
  return data
}

export async function getStatus(): Promise<RequestAuditProcessingStatus> {
  const { data } = await apiClient.get<RequestAuditProcessingStatus>(`${basePath}/status`)
  return data
}

export async function getProcessingStatus(): Promise<RequestAuditProcessingStatus> {
  const { data } = await apiClient.get<RequestAuditProcessingStatus>(`${basePath}/processing-status`)
  return data
}

export async function listModels(): Promise<RequestAuditModelGroup[]> {
  const { data } = await apiClient.get<RequestAuditModelGroup[]>(`${basePath}/models`)
  return data
}

export const getModels = listModels

export async function getSummary(filter: RequestAuditFileFilter = {}): Promise<RequestAuditFileSummary> {
  const { data } = await apiClient.get<RequestAuditFileSummary>(`${basePath}/summary`, {
    params: filterParams(filter),
  })
  return data
}

export async function getTree(filter: RequestAuditFileFilter = {}): Promise<RequestAuditTreeEntry[]> {
  const { data } = await apiClient.get<RequestAuditTreeEntry[]>(`${basePath}/tree`, {
    params: filterParams(filter),
  })
  return data
}

export async function getNodes(filter: RequestAuditFileFilter = {}): Promise<RequestAuditNodeSummary[]> {
  const { data } = await apiClient.get<RequestAuditNodeSummary[]>(`${basePath}/nodes`, {
    params: filterParams(filter),
  })
  return data
}

export async function listFiles(
  query: RequestAuditFileQuery = {},
  pageOverride?: number,
  pageSizeOverride?: number,
): Promise<PaginatedResponse<RequestAuditFileIndex>> {
  const { page: queryPage, page_size: queryPageSize, ...filter } = query
  const page = pageOverride ?? queryPage
  const pageSize = pageSizeOverride ?? queryPageSize
  const params = filterParams(filter)
  if (page !== undefined) params.page = page
  if (pageSize !== undefined) params.page_size = pageSize
  const { data } = await apiClient.get<PaginatedResponse<RequestAuditFileIndex>>(`${basePath}/files`, {
    params,
  })
  return data
}

export async function getFile(id: number): Promise<RequestAuditFileDetail> {
  const { data } = await apiClient.get<RequestAuditFileDetail>(`${basePath}/files/${id}`)
  return data
}

export async function deleteFile(id: number): Promise<RequestAuditDeleteResult> {
  const { data } = await apiClient.delete<RequestAuditDeleteResult>(`${basePath}/files/${id}`)
  return data
}

export async function deleteFiles(ids: number[]): Promise<RequestAuditDeleteResult> {
  const { data } = await apiClient.post<RequestAuditDeleteResult>(`${basePath}/delete`, { ids })
  return data
}

export async function deleteByFilter(
  filter: RequestAuditFileFilter = {},
  options: RequestAuditDeleteByFilterOptions = {},
): Promise<RequestAuditDeleteResult> {
  const params = filterParams(filter)
  if (options.all !== undefined) params.all = options.all ? 'true' : 'false'
  const { data } = await apiClient.post<RequestAuditDeleteResult>(`${basePath}/delete-by-filter`, undefined, { params })
  return data
}

export async function reindexLocal(): Promise<RequestAuditReindexResult> {
  const { data } = await apiClient.post<RequestAuditReindexResult>(`${basePath}/reindex-local`)
  return data
}

export async function createExport(request: RequestAuditCreateExportRequest): Promise<RequestAuditExportTask> {
  const { data } = await apiClient.post<RequestAuditExportTask>(`${basePath}/exports`, request)
  return data
}

export async function getExport(id: number): Promise<RequestAuditExportTask> {
  const { data } = await apiClient.get<RequestAuditExportTask>(`${basePath}/exports/${id}`)
  return data
}

export async function cancelExport(id: number): Promise<RequestAuditExportTask> {
  const { data } = await apiClient.post<RequestAuditExportTask>(`${basePath}/exports/${id}/cancel`)
  return data
}

export async function retryExport(id: number): Promise<RequestAuditExportTask> {
  const { data } = await apiClient.post<RequestAuditExportTask>(`${basePath}/exports/${id}/retry`)
  return data
}

export async function listExportChunks(id: number): Promise<RequestAuditExportChunk[]> {
  const { data } = await apiClient.get<RequestAuditExportChunk[]>(`${basePath}/exports/${id}/chunks`)
  return data
}

export async function downloadExportChunk(exportId: number, chunkNo: number): Promise<Blob> {
  const response = await apiClient.get<Blob>(`${basePath}/exports/${exportId}/chunks/${chunkNo}/download`, {
    responseType: 'blob',
  })
  return response.data
}

export const requestAuditAPI = {
  getConfig,
  updateConfig,
  getStatus,
  getProcessingStatus,
  listModels,
  getModels,
  getSummary,
  getTree,
  getNodes,
  listFiles,
  getFile,
  deleteFile,
  deleteFiles,
  deleteByFilter,
  reindexLocal,
  createExport,
  getExport,
  cancelExport,
  retryExport,
  listExportChunks,
  downloadExportChunk,
}

export default requestAuditAPI
