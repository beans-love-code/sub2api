import { describe, expect, it } from 'vitest'
import { mount } from '@vue/test-utils'

vi.mock('vue-i18n', () => ({
  useI18n: () => ({ t: (key: string) => key }),
}))

import RequestAuditModelPicker from '../RequestAuditModelPicker.vue'

const modelGroups = [
  {
    label: 'OpenAI',
    value: 'openai',
    models: [
      { label: 'GPT-4o', value: 'gpt-4o', description: 'chat' },
      { label: 'GPT-4o Mini', value: 'gpt-4o-mini', description: 'chat' },
    ],
  },
  {
    label: 'Anthropic',
    value: 'anthropic',
    models: [{ label: 'Claude Sonnet 4', value: 'claude-sonnet-4', description: 'messages' }],
  },
]

function mountPicker(props: Partial<InstanceType<typeof RequestAuditModelPicker>['$props']> = {}) {
  return mount(RequestAuditModelPicker, {
    props: {
      modelValue: [],
      mode: 'selected',
      groups: modelGroups,
      ...props,
    },
    global: {
      mocks: {
        $t: (key: string) => key,
      },
    },
  })
}

describe('RequestAuditModelPicker', () => {
  it('renders supplier groups with total and selected counts', () => {
    const wrapper = mountPicker({ modelValue: ['gpt-4o'] })

    const groups = wrapper.findAll('[data-test="request-audit-model-group"]')
    expect(groups).toHaveLength(2)
    expect(groups[0].text()).toContain('OpenAI')
    expect(groups[0].text()).toContain('1/2')
    expect(groups[1].text()).toContain('Anthropic')
    expect(groups[1].text()).toContain('0/1')
  })

  it('filters by model name, supplier name and description', async () => {
    const wrapper = mountPicker()

    await wrapper.get('[data-test="request-audit-model-search"]').setValue('claude')
    expect(wrapper.findAll('[data-test="request-audit-model-option"]')).toHaveLength(1)
    expect(wrapper.get('[data-test="request-audit-model-option"]').text()).toContain('claude-sonnet-4')

    await wrapper.get('[data-test="request-audit-model-search"]').setValue('OpenAI')
    expect(wrapper.findAll('[data-test="request-audit-model-option"]')).toHaveLength(2)

    await wrapper.get('[data-test="request-audit-model-search"]').setValue('messages')
    expect(wrapper.findAll('[data-test="request-audit-model-option"]')).toHaveLength(1)
    expect(wrapper.get('[data-test="request-audit-model-option"]').text()).toContain('claude-sonnet-4')
  })

  it('collapses groups without changing the selection', async () => {
    const wrapper = mountPicker({ modelValue: ['gpt-4o'] })

    await wrapper.findAll('[data-test="request-audit-model-group-toggle"]')[0].trigger('click')

    expect(wrapper.findAll('[data-test="request-audit-model-option"]')).toHaveLength(1)
    expect(wrapper.emitted('update:modelValue')).toBeUndefined()
  })

  it('selects a supplier group and all currently visible results', async () => {
    const wrapper = mountPicker()

    await wrapper.findAll('[data-test="request-audit-model-group-select"]')[0].trigger('click')
    expect(wrapper.emitted('update:modelValue')?.[0]).toEqual([['gpt-4o', 'gpt-4o-mini']])

    await wrapper.setProps({ modelValue: ['gpt-4o', 'gpt-4o-mini'] })
    await wrapper.get('[data-test="request-audit-model-search"]').setValue('messages')
    await wrapper.get('[data-test="request-audit-model-select-all"]').trigger('click')
    expect(wrapper.emitted('update:modelValue')?.[1]).toEqual([['gpt-4o', 'gpt-4o-mini', 'claude-sonnet-4']])
  })

  it('selects the complete supplier group even when search filters its visible models', async () => {
    const wrapper = mountPicker()

    await wrapper.get('[data-test="request-audit-model-search"]').setValue('gpt-4o-mini')
    expect(wrapper.findAll('[data-test="request-audit-model-option"]')).toHaveLength(1)
    await wrapper.get('[data-test="request-audit-model-group-select"]').trigger('click')

    expect(wrapper.emitted('update:modelValue')).toEqual([[['gpt-4o', 'gpt-4o-mini']]])
  })

  it('emits the exact model value when selecting a grouped option', async () => {
    const wrapper = mountPicker()

    await wrapper.get('[data-test="request-audit-model-search"]').setValue('claude')
    await wrapper.get('[data-test="request-audit-model-option"]').trigger('click')

    expect(wrapper.emitted('update:modelValue')).toEqual([[['claude-sonnet-4']]])
  })

  it('adds a trimmed exact model name when no model candidates exist', async () => {
    const wrapper = mountPicker({ groups: [] })

    await wrapper.get('[data-test="request-audit-model-search"]').setValue('  custom-model-v1  ')
    await wrapper.get('[data-test="request-audit-model-add"]').trigger('click')

    expect(wrapper.emitted('update:modelValue')).toEqual([[['custom-model-v1']]])
    expect(wrapper.get<HTMLInputElement>('[data-test="request-audit-model-search"]').element.value).toBe('')
  })

  it('uses the original candidate value for a case-insensitive exact match', async () => {
    const wrapper = mountPicker()

    await wrapper.get('[data-test="request-audit-model-search"]').setValue('GPT-4O')
    await wrapper.get('[data-test="request-audit-model-add"]').trigger('click')

    expect(wrapper.emitted('update:modelValue')).toEqual([[['gpt-4o']]])
  })

  it('does not add blank or case-insensitive duplicate model names', async () => {
    const wrapper = mountPicker({ modelValue: ['gpt-4o'] })
    const addButton = wrapper.get<HTMLButtonElement>('[data-test="request-audit-model-add"]')

    expect(addButton.element.disabled).toBe(true)

    await wrapper.get('[data-test="request-audit-model-search"]').setValue('  GPT-4O  ')

    expect(addButton.element.disabled).toBe(true)
    await addButton.trigger('click')
    expect(wrapper.emitted('update:modelValue')).toBeUndefined()
  })

  it('switches to the explicit all-model mode and clears the allowlist', async () => {
    const wrapper = mountPicker({ modelValue: ['gpt-4o'], mode: 'selected' })

    await wrapper.get('[data-test="request-audit-model-mode-all"]').trigger('click')

    expect(wrapper.emitted('update:mode')).toEqual([['all']])
    expect(wrapper.emitted('update:modelValue')).toEqual([[[]]])
  })

  it('shows validation when selected mode has no models', () => {
    const wrapper = mountPicker({ invalid: true })

    expect(wrapper.get('[data-test="request-audit-model-invalid"]').exists()).toBe(true)
  })
})
