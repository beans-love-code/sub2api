export interface GroupUsageSummary {
  today_cost: number
  yesterday_cost: number
  total_cost: number
  source_today_cost: number
  source_total_cost: number
}

export interface GroupUsageSummaryResponse {
  today_cost?: number
  yesterday_cost?: number
  total_cost?: number
  source_today_cost?: number
  source_total_cost?: number
}

export function normalizeGroupUsageSummary(item: GroupUsageSummaryResponse): GroupUsageSummary {
  return {
    today_cost: item.today_cost ?? 0,
    yesterday_cost: item.yesterday_cost ?? 0,
    total_cost: item.total_cost ?? 0,
    source_today_cost: item.source_today_cost ?? 0,
    source_total_cost: item.source_total_cost ?? 0,
  }
}
