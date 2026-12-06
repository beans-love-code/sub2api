import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import type { AdminUser } from '@/types'

vi.mock('vue-i18n', () => ({
  useI18n: () => ({
    t: (key: string, params?: Record<string, unknown>) => (
      key === 'admin.requestAudit.unknownUser'
        ? `User #${String(params?.id)}`
        : key
    ),
  }),
}))

const { listUsers, getUserById } = vi.hoisted(() => ({
  listUsers: vi.fn(),
  getUserById: vi.fn(),
}))

vi.mock('@/api/admin', () => ({
  adminAPI: {
    users: {
      list: listUsers,
      getById: getUserById,
    },
  },
}))

import RequestAuditExcludedUserPicker from '../RequestAuditExcludedUserPicker.vue'

const alice = {
  id: 42,
  email: 'alice@example.com',
  username: 'Alice',
  status: 'active',
} as AdminUser

const bob = {
  id: 43,
  email: 'bob@example.com',
  username: 'Bob',
  status: 'active',
} as AdminUser

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((promiseResolve, promiseReject) => {
    resolve = promiseResolve
    reject = promiseReject
  })

  return { promise, resolve, reject }
}

function mountPicker(modelValue: number[] = []) {
  return mount(RequestAuditExcludedUserPicker, {
    props: { modelValue },
    global: {
      mocks: {
        $t: (key: string) => key,
      },
    },
  })
}

describe('RequestAuditExcludedUserPicker', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    listUsers.mockReset()
    getUserById.mockReset()
    getUserById.mockResolvedValue(alice)
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('debounces a remote search and emits the selected user ID', async () => {
    listUsers.mockResolvedValue({ items: [alice], total: 1 })
    const wrapper = mountPicker()

    await wrapper.get('[data-test="request-audit-user-search"]').setValue('alice')
    await vi.advanceTimersByTimeAsync(300)
    await flushPromises()

    expect(listUsers).toHaveBeenCalledWith(1, 10, { search: 'alice' })
    await wrapper.get('[data-test="request-audit-user-option"]').trigger('click')

    expect(wrapper.emitted('update:modelValue')).toEqual([[[42]]])
  })

  it('keeps an unresolved configured ID visible instead of dropping it', async () => {
    getUserById.mockRejectedValue(new Error('not found'))
    const wrapper = mountPicker([99])
    await flushPromises()

    const chipText = wrapper.get('[data-test="request-audit-user-chip"]').text()
    expect(chipText.match(/#99/g)).toHaveLength(1)
    expect(wrapper.emitted('update:modelValue')).toBeUndefined()
  })

  it('keeps the latest search result when an older request resolves last', async () => {
    const firstSearch = deferred<{ items: AdminUser[]; total: number }>()
    const secondSearch = deferred<{ items: AdminUser[]; total: number }>()
    listUsers
      .mockImplementationOnce(() => firstSearch.promise)
      .mockImplementationOnce(() => secondSearch.promise)
    const wrapper = mountPicker()
    const input = wrapper.get('[data-test="request-audit-user-search"]')

    await input.setValue('alice')
    await vi.advanceTimersByTimeAsync(300)
    await input.setValue('bob')
    await vi.advanceTimersByTimeAsync(300)

    secondSearch.resolve({ items: [bob], total: 1 })
    await flushPromises()
    expect(wrapper.text()).toContain('bob@example.com')

    firstSearch.resolve({ items: [alice], total: 1 })
    await flushPromises()
    expect(wrapper.text()).toContain('bob@example.com')
    expect(wrapper.text()).not.toContain('alice@example.com')
  })

  it('keeps loading active when an older request resolves before the latest request', async () => {
    const firstSearch = deferred<{ items: AdminUser[]; total: number }>()
    const secondSearch = deferred<{ items: AdminUser[]; total: number }>()
    listUsers
      .mockImplementationOnce(() => firstSearch.promise)
      .mockImplementationOnce(() => secondSearch.promise)
    const wrapper = mountPicker()
    const input = wrapper.get('[data-test="request-audit-user-search"]')

    await input.setValue('alice')
    await vi.advanceTimersByTimeAsync(300)
    await input.setValue('bob')
    await vi.advanceTimersByTimeAsync(300)

    firstSearch.resolve({ items: [alice], total: 1 })
    await flushPromises()
    expect(wrapper.text()).toContain('common.loading')
    expect(wrapper.text()).not.toContain('alice@example.com')

    secondSearch.resolve({ items: [bob], total: 1 })
    await flushPromises()
    expect(wrapper.text()).not.toContain('common.loading')
    expect(wrapper.text()).toContain('bob@example.com')
  })

  it('removes an excluded user from the selection', async () => {
    const wrapper = mountPicker([42])
    await flushPromises()

    await wrapper.get('[data-test="request-audit-user-remove"]').trigger('click')

    expect(wrapper.emitted('update:modelValue')).toEqual([[[]]])
  })
})
