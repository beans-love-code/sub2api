import { describe, expect, it } from 'vitest'
import { normalizeGroupUsageSummary } from '@/views/admin/groupUsageSummary'

describe('group usage summary mapping', () => {
  it('preserves consumer and source actual costs', () => {
    expect(normalizeGroupUsageSummary({
      today_cost: 1.25,
      yesterday_cost: 2.25,
      total_cost: 8.5,
      source_today_cost: 2.75,
      source_total_cost: 12.5,
    })).toEqual({
      today_cost: 1.25,
      yesterday_cost: 2.25,
      total_cost: 8.5,
      source_today_cost: 2.75,
      source_total_cost: 12.5,
    })
  })

  it('defaults missing fields for older API responses', () => {
    expect(normalizeGroupUsageSummary({ total_cost: 3 })).toEqual({
      today_cost: 0,
      yesterday_cost: 0,
      total_cost: 3,
      source_today_cost: 0,
      source_total_cost: 0,
    })
  })
})
