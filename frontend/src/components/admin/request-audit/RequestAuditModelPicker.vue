<template>
  <div class="space-y-3" data-test="request-audit-model-picker">
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div>
        <p class="text-sm font-medium text-gray-800 dark:text-gray-100">{{ props.title || t('admin.requestAudit.modelScope') }}</p>
        <p class="mt-1 text-xs text-gray-500 dark:text-gray-400">{{ props.hint || t('admin.requestAudit.modelScopeHint') }}</p>
      </div>
      <div v-if="props.showMode" class="inline-flex rounded-lg border border-gray-200 bg-gray-50 p-1 dark:border-dark-600 dark:bg-dark-800" role="group" :aria-label="t('admin.requestAudit.modelScope')">
        <button
          type="button"
          data-test="request-audit-model-mode-all"
          class="rounded-md px-3 py-1.5 text-xs font-medium transition-colors"
          :class="props.mode === 'all' ? 'bg-white text-primary-700 shadow-sm dark:bg-dark-700 dark:text-primary-300' : 'text-gray-500 hover:text-gray-800 dark:text-gray-400 dark:hover:text-gray-100'"
          @click="selectAllMode"
        >
          {{ t('admin.requestAudit.allModels') }}
        </button>
        <button
          type="button"
          data-test="request-audit-model-mode-selected"
          class="rounded-md px-3 py-1.5 text-xs font-medium transition-colors"
          :class="props.mode === 'selected' ? 'bg-white text-primary-700 shadow-sm dark:bg-dark-700 dark:text-primary-300' : 'text-gray-500 hover:text-gray-800 dark:text-gray-400 dark:hover:text-gray-100'"
          @click="selectSelectedMode"
        >
          {{ t('admin.requestAudit.selectedModels') }}
        </button>
      </div>
    </div>

    <div v-if="props.showMode && props.mode === 'all'" class="flex items-start gap-3 rounded-lg border border-blue-200 bg-blue-50 px-3 py-3 text-sm text-blue-800 dark:border-blue-900/50 dark:bg-blue-900/20 dark:text-blue-200">
      <Icon name="infoCircle" size="sm" class="mt-0.5 shrink-0" />
      <span>{{ t('admin.requestAudit.allModelsHint') }}</span>
    </div>

    <template v-else>
      <div class="flex items-stretch gap-2">
        <div class="relative min-w-0 flex-1">
          <Icon name="search" size="sm" class="pointer-events-none absolute left-3 top-1/2 -translate-y-1/2 text-gray-400" />
          <input
            v-model="searchQuery"
            type="search"
            data-test="request-audit-model-search"
            class="input w-full pl-9"
            :placeholder="t('admin.requestAudit.searchModels')"
            :aria-label="t('admin.requestAudit.searchModels')"
            @keydown.enter.prevent="addExactModel"
          />
        </div>
        <button
          type="button"
          data-test="request-audit-model-add"
          class="btn btn-secondary shrink-0 px-3 disabled:cursor-not-allowed disabled:opacity-50"
          :disabled="!canAddModel"
          @click="addExactModel"
        >
          <Icon name="plus" size="sm" class="mr-1.5" />
          {{ t('admin.requestAudit.addModel') }}
        </button>
      </div>

      <div class="flex flex-wrap items-center gap-2 text-xs">
        <span class="text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.selectedModelsCount', { count: props.modelValue.length }) }}</span>
        <button type="button" data-test="request-audit-model-select-all" class="font-medium text-primary-600 hover:text-primary-700 dark:text-primary-400" @click="selectVisibleModels">
          {{ t('admin.requestAudit.selectVisibleModels') }}
        </button>
        <button type="button" data-test="request-audit-model-clear" class="font-medium text-gray-500 hover:text-gray-700 dark:text-gray-400 dark:hover:text-gray-200" @click="clearModels">
          {{ t('admin.requestAudit.clearModels') }}
        </button>
      </div>

      <div class="max-h-80 overflow-y-auto rounded-lg border border-gray-200 bg-white dark:border-dark-600 dark:bg-dark-800">
        <section
          v-for="group in filteredGroups"
          :key="group.value"
          data-test="request-audit-model-group"
          class="border-b border-gray-200 last:border-b-0 dark:border-dark-700"
        >
          <div class="flex h-11 items-center gap-2 bg-gray-50 px-2 dark:bg-dark-900">
            <button
              type="button"
              data-test="request-audit-model-group-toggle"
              class="flex min-w-0 flex-1 items-center gap-2 rounded px-1.5 py-1 text-left hover:bg-gray-100 dark:hover:bg-dark-700"
              :aria-expanded="isGroupExpanded(group.value)"
              :aria-label="isGroupExpanded(group.value) ? t('admin.requestAudit.collapseModelGroup', { group: group.label }) : t('admin.requestAudit.expandModelGroup', { group: group.label })"
              @click="toggleGroup(group.value)"
            >
              <Icon :name="isGroupExpanded(group.value) ? 'chevronDown' : 'chevronRight'" size="xs" class="shrink-0 text-gray-400" />
              <span class="min-w-0 flex-1 truncate text-sm font-semibold text-gray-800 dark:text-gray-100">{{ group.label }}</span>
              <span class="shrink-0 text-xs tabular-nums text-gray-500 dark:text-gray-400">{{ selectedCount(group.allModels) }}/{{ group.allModels.length }}</span>
            </button>
            <button
              type="button"
              data-test="request-audit-model-group-select"
              class="shrink-0 rounded px-2 py-1 text-xs font-medium text-primary-600 hover:bg-primary-50 dark:text-primary-400 dark:hover:bg-primary-900/20"
              @click="toggleGroupModels(group.allModels)"
            >
              {{ areAllSelected(group.allModels) ? t('admin.requestAudit.clearModelGroup') : t('admin.requestAudit.selectModelGroup') }}
            </button>
          </div>
          <div v-if="isGroupExpanded(group.value)">
            <button
              v-for="model in group.models"
              :key="model.value"
              type="button"
              data-test="request-audit-model-option"
              class="flex min-h-12 w-full items-center gap-3 border-t border-gray-100 px-3 py-2 text-left text-sm hover:bg-gray-50 dark:border-dark-700 dark:hover:bg-dark-700"
              @click="toggleModel(model.value)"
            >
              <span class="flex h-4 w-4 shrink-0 items-center justify-center rounded border" :class="isSelected(model.value) ? 'border-primary-600 bg-primary-600 text-white' : 'border-gray-300 dark:border-dark-500'">
                <Icon v-if="isSelected(model.value)" name="check" size="xs" />
              </span>
              <span class="min-w-0 flex-1">
                <span class="block truncate font-mono text-gray-800 dark:text-gray-100">{{ model.value }}</span>
                <span v-if="model.description" class="mt-0.5 block truncate text-xs text-gray-500 dark:text-gray-400">{{ model.description }}</span>
              </span>
            </button>
          </div>
        </section>
        <p v-if="filteredGroups.length === 0" class="px-3 py-8 text-center text-sm text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.noMatchingModels') }}</p>
      </div>

      <div v-if="props.modelValue.length > 0" class="flex flex-wrap gap-2" data-test="request-audit-model-chips">
        <span v-for="model in props.modelValue" :key="model" class="inline-flex max-w-full items-center gap-1.5 rounded-full bg-primary-50 px-2.5 py-1 text-xs font-medium text-primary-700 dark:bg-primary-900/30 dark:text-primary-300">
          <span class="max-w-64 truncate font-mono">{{ model }}</span>
          <button type="button" data-test="request-audit-model-remove" class="rounded-full p-0.5 hover:bg-primary-100 dark:hover:bg-primary-900/50" :aria-label="t('admin.requestAudit.removeModel', { model })" @click="removeModel(model)">
            <Icon name="x" size="xs" />
          </button>
        </span>
      </div>

      <p v-if="props.invalid" data-test="request-audit-model-invalid" class="text-xs text-red-600 dark:text-red-400">{{ t('admin.requestAudit.modelsRequired') }}</p>
    </template>
  </div>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import type { RequestAuditModelGroup, RequestAuditModelOption } from '@/api/admin'
import Icon from '@/components/icons/Icon.vue'

const { t } = useI18n()

interface Props {
  modelValue: string[]
  mode: 'all' | 'selected'
  groups: RequestAuditModelGroup[]
  invalid?: boolean
  showMode?: boolean
  title?: string
  hint?: string
}

const props = withDefaults(defineProps<Props>(), { invalid: false, showMode: true, title: '', hint: '' })
const emit = defineEmits<{
  'update:modelValue': [value: string[]]
  'update:mode': [value: 'all' | 'selected']
}>()

const searchQuery = ref('')
const collapsedGroups = ref(new Set<string>())
const catalogModels = computed(() => props.groups.flatMap(group => group.models))
type FilteredModelGroup = RequestAuditModelGroup & { allModels: RequestAuditModelOption[] }
const modelToAdd = computed(() => {
  const value = searchQuery.value.trim()
  if (!value) return ''
  return catalogModels.value.find(model =>
    model.value.toLowerCase() === value.toLowerCase()
    || model.label.toLowerCase() === value.toLowerCase(),
  )?.value ?? value
})
const canAddModel = computed(() => Boolean(modelToAdd.value) && !isSelected(modelToAdd.value))
const filteredGroups = computed<FilteredModelGroup[]>(() => {
  const query = searchQuery.value.trim().toLowerCase()
  if (!query) return props.groups.map(group => ({ ...group, allModels: group.models }))
  return props.groups.flatMap(group => {
    const groupMatches = group.label.toLowerCase().includes(query) || group.value.toLowerCase().includes(query)
    const models = groupMatches
      ? group.models
      : group.models.filter(model => modelMatches(model, query))
    return models.length > 0 ? [{ ...group, models, allModels: group.models }] : []
  })
})

function isSelected(model: string) {
  return props.modelValue.some(value => value.toLowerCase() === model.toLowerCase())
}

function selectAllMode() {
  emit('update:mode', 'all')
  emit('update:modelValue', [])
}

function selectSelectedMode() {
  emit('update:mode', 'selected')
}

function toggleModel(model: string) {
  if (isSelected(model)) {
    removeModel(model)
    return
  }
  emit('update:modelValue', [...props.modelValue, model])
}

function modelMatches(model: RequestAuditModelOption, query: string) {
  return model.value.toLowerCase().includes(query)
    || model.label.toLowerCase().includes(query)
    || (model.description?.toLowerCase().includes(query) ?? false)
}

function isGroupExpanded(groupValue: string) {
  return searchQuery.value.trim() !== '' || !collapsedGroups.value.has(groupValue)
}

function toggleGroup(groupValue: string) {
  const next = new Set(collapsedGroups.value)
  if (next.has(groupValue)) next.delete(groupValue)
  else next.add(groupValue)
  collapsedGroups.value = next
}

function selectedCount(models: RequestAuditModelOption[]) {
  return models.filter(model => isSelected(model.value)).length
}

function areAllSelected(models: RequestAuditModelOption[]) {
  return models.length > 0 && models.every(model => isSelected(model.value))
}

function toggleGroupModels(models: RequestAuditModelOption[]) {
  if (areAllSelected(models)) {
    const values = new Set(models.map(model => model.value.toLowerCase()))
    emit('update:modelValue', props.modelValue.filter(value => !values.has(value.toLowerCase())))
    return
  }
  addModels(models.map(model => model.value))
}

function addExactModel() {
  if (!canAddModel.value) return
  emit('update:modelValue', [...props.modelValue, modelToAdd.value])
  searchQuery.value = ''
}

function removeModel(model: string) {
  emit('update:modelValue', props.modelValue.filter(value => value.toLowerCase() !== model.toLowerCase()))
}

function selectVisibleModels() {
  addModels(filteredGroups.value.flatMap(group => group.models.map(model => model.value)))
}

function addModels(models: string[]) {
  const next = [...props.modelValue]
  for (const model of models) {
    if (!next.some(value => value.toLowerCase() === model.toLowerCase())) next.push(model)
  }
  emit('update:modelValue', next)
}

function clearModels() {
  emit('update:modelValue', [])
}
</script>
