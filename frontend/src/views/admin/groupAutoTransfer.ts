import type { AdminGroup, GroupPlatform } from '@/types'

export type AutoTransferRole = 'none' | 'use' | 'standby' | 'needs_replenishment'

export function getAutoTransferRole(group: Pick<AdminGroup, 'auto_transfer_role' | 'auto_transfer_needs_replenishment'>): AutoTransferRole {
  if (group.auto_transfer_role === 'use') return 'use'
  if (group.auto_transfer_role === 'standby') {
    return group.auto_transfer_needs_replenishment ? 'needs_replenishment' : 'standby'
  }
  return 'none'
}

export function filterAutoTransferCandidates(
  groups: AdminGroup[],
  useGroup: Pick<AdminGroup, 'id' | 'platform'>,
  selectedGroupIDs: number[] = []
): AdminGroup[] {
  const selected = new Set(selectedGroupIDs)
  return groups.filter((group) => {
    if (group.id === useGroup.id || group.platform === 'composite' || group.platform !== useGroup.platform) {
      return false
    }
    if (group.status !== 'active' && !selected.has(group.id)) return false

    const role = getAutoTransferRole(group)
    if (role === 'use') return false
    if (group.auto_transfer_role === 'standby' && group.auto_transfer_use_group_id !== useGroup.id) {
      return false
    }
    return true
  })
}

export function filterAutoTransferArchiveCandidates(
  groups: AdminGroup[],
  useGroup: Pick<AdminGroup, 'id' | 'platform'>,
  standbyGroupIDs: number[] = [],
  selectedArchiveGroupID: number | null = null
): AdminGroup[] {
  const standbyIDs = new Set(standbyGroupIDs)
  return groups.filter((group) => {
    if (
      group.id === useGroup.id ||
      group.platform === 'composite' ||
      group.platform !== useGroup.platform ||
      standbyIDs.has(group.id)
    ) {
      return false
    }
    if (group.status !== 'active' && group.id !== selectedArchiveGroupID) return false

    const role = getAutoTransferRole(group)
    if (role === 'use' || group.auto_transfer_role === 'standby') return false
    return true
  })
}

export function isAutoTransferPlatform(platform: GroupPlatform): boolean {
  return platform !== 'composite'
}
