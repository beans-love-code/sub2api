import type {
  GroupAutoTransferEndCondition,
  GroupAutoTransferOperationSourceStats,
  GroupAutoTransferStandby,
} from '@/api/admin/groups'

export const AUTO_TRANSFER_END_CONDITIONS: GroupAutoTransferEndCondition[] = [
  'all_rate_limited',
  'all_overloaded',
  'all_temp_cooling',
  'all_disabled_or_expired',
  'all_unschedulable',
]

export const AUTO_TRANSFER_DIALOG_PANEL_CLASS =
  '!max-w-[min(1840px,calc(100vw-32px))] xl:!max-h-[calc(100vh-32px)]'

export const AUTO_TRANSFER_OPS_LAYOUT_CLASS =
  'grid gap-5 xl:grid-cols-[minmax(360px,0.9fr)_minmax(0,1.5fr)] xl:items-start'

export function defaultAutoTransferOperationDate(date = new Date()): string {
  if (Number.isNaN(date.getTime())) return ''
  const year = date.getFullYear()
  const month = String(date.getMonth() + 1).padStart(2, '0')
  const day = String(date.getDate()).padStart(2, '0')
  return `${year}-${month}-${day}`
}

export function formatAutoTransferDuration(totalSeconds: number | null | undefined): string {
  const seconds = Math.max(0, Math.floor(totalSeconds ?? 0))
  if (seconds < 60) return `${seconds}s`

  const minutes = Math.floor(seconds / 60)
  if (minutes < 60) return `${minutes}m`

  const hours = Math.floor(minutes / 60)
  const remainingMinutes = minutes % 60
  if (hours < 24) {
    return remainingMinutes > 0 ? `${hours}h ${remainingMinutes}m` : `${hours}h`
  }

  const days = Math.floor(hours / 24)
  const remainingHours = hours % 24
  return remainingHours > 0 ? `${days}d ${remainingHours}h` : `${days}d`
}

export function getAutoTransferBatchStatusTone(status: string): string {
  switch (status) {
    case 'active':
      return 'bg-emerald-100 text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-300'
    case 'ended':
      return 'bg-amber-100 text-amber-700 dark:bg-amber-900/30 dark:text-amber-300'
    case 'superseded':
      return 'bg-gray-100 text-gray-600 dark:bg-dark-700 dark:text-gray-300'
    default:
      return 'bg-slate-100 text-slate-600 dark:bg-dark-700 dark:text-gray-300'
  }
}

export interface AutoTransferSourceOption {
  id: number
  name: string
}

export function buildAutoTransferSourceOptions(input: {
  standbyGroups?: Pick<GroupAutoTransferStandby, 'group_id' | 'group_name'>[]
  sourceStats?: Pick<GroupAutoTransferOperationSourceStats, 'source_group_id' | 'source_group_name'>[]
  selectedSourceID?: number | null
  groupNameByID?: (id: number) => string
}): AutoTransferSourceOption[] {
  const seen = new Set<number>()
  const options: AutoTransferSourceOption[] = []
  const push = (id: number | null | undefined, name?: string) => {
    if (!id || seen.has(id)) return
    seen.add(id)
    options.push({ id, name: name || input.groupNameByID?.(id) || `#${id}` })
  }

  input.standbyGroups?.forEach((group) => push(group.group_id, group.group_name))
  input.sourceStats?.forEach((stat) => push(stat.source_group_id, stat.source_group_name))
  push(input.selectedSourceID)

  return options
}
