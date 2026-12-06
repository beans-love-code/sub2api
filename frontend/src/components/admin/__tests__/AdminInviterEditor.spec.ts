import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import AdminInviterEditor from '../AdminInviterEditor.vue'

const { put, lookupUsers, listAgentCustomers, addAgentCustomers, updateAgentCustomerRebateRate, showError, showSuccess } = vi.hoisted(() => ({ put: vi.fn(), lookupUsers: vi.fn(), listAgentCustomers: vi.fn(), addAgentCustomers: vi.fn(), updateAgentCustomerRebateRate: vi.fn(), showError: vi.fn(), showSuccess: vi.fn() }))
vi.mock('@/api/client', () => ({ apiClient: { put } }))
vi.mock('@/api/admin/affiliates', () => ({ affiliatesAPI: { lookupUsers, listAgentCustomers, addAgentCustomers, updateAgentCustomerRebateRate } }))
vi.mock('@/stores/app', () => ({ useAppStore: () => ({ showError, showSuccess }) }))
const agent = { id: 2, email: 'agent@example.test', username: 'agent' }
const oldCustomer = { id: 3, email: 'old@example.test', username: 'old' }
const first = { id: 4, email: 'first@example.test', username: 'first' }
const second = { id: 5, email: 'second@example.test', username: 'second' }
function button(wrapper: ReturnType<typeof mount>, text: string) { return wrapper.findAll('button').find(b => b.text() === text)! }
function make(enabled = true) { return mount(AdminInviterEditor, { props: { user: agent, agentEnabled: enabled } }) }
async function chooseTwo(wrapper: ReturnType<typeof mount>) {
  lookupUsers.mockResolvedValue([agent, oldCustomer, first, second])
  await wrapper.get('input[aria-label="搜索客户"]').setValue('example')
  await wrapper.get('form').trigger('submit.prevent'); await flushPromises()
  await wrapper.get('input[aria-label="选择客户 4"]').setValue(true)
  await wrapper.get('input[aria-label="选择客户 5"]').setValue(true)
}
describe('AdminInviterEditor agent customer management', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    listAgentCustomers.mockResolvedValue({ items: [oldCustomer], total: 1 })
    addAgentCustomers.mockResolvedValue({ added: 2, already_bound: 0 })
    put.mockResolvedValue({ data: {} })
  })
  it('adds several customers to the selected agent and retains existing customers', async () => {
    const wrapper = make(); await flushPromises()
    expect(listAgentCustomers).toHaveBeenCalledWith(2, 1, 20)
    await chooseTwo(wrapper)
    expect(wrapper.find('input[aria-label="选择客户 2"]').exists()).toBe(false)
    expect(wrapper.get('input[aria-label="选择客户 3"]').attributes('disabled')).toBeDefined()
    listAgentCustomers.mockResolvedValue({ items: [second, first, oldCustomer], total: 3 })
    await button(wrapper, '添加所选客户').trigger('click'); await flushPromises()
    expect(addAgentCustomers).toHaveBeenCalledWith(2, [4, 5])
    expect(put).not.toHaveBeenCalled()
    expect(wrapper.text()).toContain('已绑定客户（3）')
    for (const email of ['old@example.test', 'first@example.test', 'second@example.test']) expect(wrapper.text()).toContain(email)
    expect(button(wrapper, '添加所选客户').attributes('disabled')).toBeDefined()
  })
  it('preserves selections and existing customers when another agent owns a customer', async () => {
    const wrapper = make(); await flushPromises(); await chooseTwo(wrapper)
    addAgentCustomers.mockRejectedValue({ message: '客户已绑定其他代理商' })
    await button(wrapper, '添加所选客户').trigger('click'); await flushPromises()
    expect(showError).toHaveBeenCalledWith('客户已绑定其他代理商')
    expect(wrapper.text()).toContain('待添加 2 位客户')
    expect(wrapper.text()).toContain('old@example.test')
    expect(put).not.toHaveBeenCalled()
  })
  it('removes only the explicitly confirmed customer using the selected agent as the expected inviter', async () => {
    const wrapper = make(); await flushPromises()
    await wrapper.get('button[aria-label="移除客户 3"]').trigger('click')
    expect(put).not.toHaveBeenCalled()
    listAgentCustomers.mockResolvedValue({ items: [], total: 0 })
    await button(wrapper, '确认移除').trigger('click'); await flushPromises()
    expect(put).toHaveBeenCalledWith('/admin/affiliates/users/3/inviter', { inviter_id: null, expected_inviter_id: 2 })
    expect(wrapper.text()).toContain('已绑定客户（0）')
  })
  it('shows existing customers for disabled agents and prevents adding before activation is saved', async () => {
    const wrapper = make(false); await flushPromises()
    expect(wrapper.text()).toContain('old@example.test')
    expect(wrapper.text()).toContain('请先开通并保存代理商权限')
    expect(wrapper.find('form').exists()).toBe(false)
    expect(addAgentCustomers).not.toHaveBeenCalled()
    expect(wrapper.find('button[aria-label="编辑客户 3 的返利比例"]').exists()).toBe(false)
    await wrapper.setProps({ agentEnabled: true })
    expect(wrapper.find('form').exists()).toBe(true)
  })
  it('keeps chosen customers across searches and supports removing a selection', async () => {
    const wrapper = make(); await flushPromises(); await chooseTwo(wrapper)
    lookupUsers.mockResolvedValue([])
    await wrapper.get('input[aria-label="搜索客户"]').setValue('no match')
    await wrapper.get('form').trigger('submit.prevent'); await flushPromises()
    expect(wrapper.text()).toContain('待添加 2 位客户')
    await wrapper.get('button[aria-label="取消选择客户 4"]').trigger('click')
    await button(wrapper, '添加所选客户').trigger('click'); await flushPromises()
    expect(addAgentCustomers).toHaveBeenCalledWith(2, [5])
  })
  it('distinguishes a decimal override, zero rebate, and inheriting the agent rate', async () => {
    listAgentCustomers.mockResolvedValue({
      items: [
        { ...oldCustomer, rebate_rate_percent: null, effective_rebate_rate_percent: 5 },
        { ...first, rebate_rate_percent: null, effective_rebate_rate_percent: 5 },
      ],
      total: 2,
    })
    const wrapper = make()
    await flushPromises()
    expect(wrapper.text()).toContain('当前返利 5%')
    const openEditor = () => wrapper.get('button[aria-label="编辑客户 3 的返利比例"]').trigger('click')
    const form = () => wrapper.get('form[aria-label="设置客户返利比例"]')
    await openEditor()
    expect(form().get('input').element.value).toBe('')
    await form().get('input').setValue('7.1255')
    await form().trigger('submit.prevent')
    expect(updateAgentCustomerRebateRate).not.toHaveBeenCalled()
    expect(showError).toHaveBeenCalledWith(expect.stringContaining('最多三位小数'))

    for (const [input, rate, effective] of [
      ['7.125', 7.125, 7.125], ['0', 0, 0], ['', null, 5],
    ] as const) {
      updateAgentCustomerRebateRate.mockResolvedValueOnce({
        rebate_rate_percent: rate,
        effective_rebate_rate_percent: effective,
      })
      listAgentCustomers.mockResolvedValueOnce({
        items: [
          { ...oldCustomer, rebate_rate_percent: rate, effective_rebate_rate_percent: effective },
          { ...first, rebate_rate_percent: null, effective_rebate_rate_percent: 5 },
        ],
        total: 2,
      })
      await form().get('input').setValue(input)
      await form().trigger('submit.prevent')
      await flushPromises()
      expect(updateAgentCustomerRebateRate).toHaveBeenLastCalledWith(agent.id, oldCustomer.id, rate)
      expect(wrapper.text()).toContain(`当前返利 ${effective}%`)
      expect(wrapper.text()).toContain(rate === null ? '代理商默认' : '客户专属')
      expect(wrapper.text()).toContain(first.email)
      await openEditor()
    }
  })
  it('supports paginated existing customers and retries a failed read', async () => {
    listAgentCustomers.mockRejectedValueOnce({ message: 'unavailable' })
    const wrapper = make(); await flushPromises()
    listAgentCustomers.mockResolvedValue({ items: [oldCustomer], total: 21 })
    await button(wrapper, '重新读取客户列表').trigger('click'); await flushPromises()
    await button(wrapper, '下一页').trigger('click'); await flushPromises()
    expect(listAgentCustomers).toHaveBeenLastCalledWith(2, 2, 20)
  })
})
