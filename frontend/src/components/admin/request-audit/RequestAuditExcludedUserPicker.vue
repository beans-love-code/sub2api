<template>
  <div class="space-y-3" data-test="request-audit-excluded-user-picker">
    <div>
      <p class="text-sm font-medium text-gray-800 dark:text-gray-100">{{ t('admin.requestAudit.excludedUsers') }}</p>
      <p class="mt-1 text-xs text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.excludedUsersHint') }}</p>
    </div>

    <div class="relative">
      <Icon name="search" size="sm" class="pointer-events-none absolute left-3 top-1/2 -translate-y-1/2 text-gray-400" />
      <input
        v-model="searchQuery"
        type="search"
        data-test="request-audit-user-search"
        class="input w-full pl-9"
        :placeholder="t('admin.requestAudit.searchUsers')"
        :aria-label="t('admin.requestAudit.searchUsers')"
        :disabled="props.disabled"
        @focus="dropdownVisible = true"
      />
      <div v-if="dropdownVisible && searchQuery.trim()" class="absolute left-0 right-0 top-full z-20 mt-1 max-h-56 overflow-y-auto rounded-lg border border-gray-200 bg-white py-1 shadow-lg dark:border-dark-600 dark:bg-dark-800">
        <div v-if="searchLoading" class="px-3 py-4 text-center text-sm text-gray-500 dark:text-gray-400">{{ t('common.loading') }}</div>
        <button v-for="user in searchResults" v-else :key="user.id" type="button" data-test="request-audit-user-option" class="flex w-full items-center gap-2 px-3 py-2 text-left text-sm hover:bg-gray-50 dark:hover:bg-dark-700" @click="selectUser(user)">
          <span class="shrink-0 font-mono text-xs text-gray-400">#{{ user.id }}</span>
          <span class="min-w-0 truncate font-medium text-gray-800 dark:text-gray-100">{{ user.username || user.email }}</span>
          <span v-if="user.username" class="min-w-0 truncate text-xs text-gray-500 dark:text-gray-400">{{ user.email }}</span>
        </button>
        <p v-if="!searchLoading && searchResults.length === 0" class="px-3 py-4 text-center text-sm text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.noMatchingUsers') }}</p>
      </div>
    </div>

    <div v-if="selectedUsers.length > 0" class="flex flex-wrap gap-2" data-test="request-audit-user-chips">
      <span v-for="entry in selectedUsers" :key="entry.id" data-test="request-audit-user-chip" class="inline-flex max-w-full items-center gap-2 rounded-full bg-amber-50 px-2.5 py-1 text-xs font-medium text-amber-800 dark:bg-amber-900/30 dark:text-amber-200">
        <span class="shrink-0 font-mono">#{{ entry.id }}</span>
        <span v-if="entry.label" class="max-w-52 truncate">{{ entry.label }}</span>
        <button type="button" data-test="request-audit-user-remove" class="rounded-full p-0.5 hover:bg-amber-100 dark:hover:bg-amber-900/50" :aria-label="t('admin.requestAudit.removeExcludedUser', { id: entry.id })" @click="removeUser(entry.id)">
          <Icon name="x" size="xs" />
        </button>
      </span>
    </div>
    <p v-else class="rounded-lg border border-dashed border-gray-200 px-3 py-4 text-center text-sm text-gray-500 dark:border-dark-600 dark:text-gray-400">{{ t('admin.requestAudit.noExcludedUsers') }}</p>
  </div>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import { adminAPI } from '@/api/admin'
import type { AdminUser } from '@/types'
import Icon from '@/components/icons/Icon.vue'

const { t } = useI18n()

interface Props {
  modelValue: number[]
  disabled?: boolean
}

const props = withDefaults(defineProps<Props>(), { disabled: false })
const emit = defineEmits<{
  'update:modelValue': [value: number[]]
}>()

const searchQuery = ref('')
const searchResults = ref<AdminUser[]>([])
const searchLoading = ref(false)
const dropdownVisible = ref(false)
const userCache = ref<Record<number, AdminUser>>({})
let searchTimer: ReturnType<typeof setTimeout> | null = null
let searchRequestId = 0

const selectedUsers = computed(() => props.modelValue.map(id => {
  const user = userCache.value[id]
  return { id, label: user ? (user.username ? `${user.username} · ${user.email}` : user.email) : '' }
}))

watch(() => props.modelValue, hydrateSelectedUsers, { immediate: true })
watch(searchQuery, value => {
  const requestId = ++searchRequestId
  if (searchTimer) clearTimeout(searchTimer)
  searchResults.value = []
  const query = value.trim()
  if (!query) {
    searchLoading.value = false
    dropdownVisible.value = false
    return
  }
  dropdownVisible.value = true
  searchTimer = setTimeout(() => { void searchUsers(query, requestId) }, 300)
})

async function hydrateSelectedUsers() {
  const unresolved = props.modelValue.filter(id => !userCache.value[id])
  if (unresolved.length === 0) return
  const results = await Promise.allSettled(unresolved.map(id => adminAPI.users.getById(id)))
  const next = { ...userCache.value }
  results.forEach((result, index) => {
    if (result.status === 'fulfilled') next[unresolved[index]] = result.value
  })
  userCache.value = next
}

async function searchUsers(query: string, requestId: number) {
  searchLoading.value = true
  try {
    const result = await adminAPI.users.list(1, 10, { search: query })
    if (requestId !== searchRequestId) return
    searchResults.value = result.items
  } catch {
    if (requestId !== searchRequestId) return
    searchResults.value = []
  } finally {
    if (requestId === searchRequestId) searchLoading.value = false
  }
}

function selectUser(user: AdminUser) {
  userCache.value = { ...userCache.value, [user.id]: user }
  if (!props.modelValue.includes(user.id)) emit('update:modelValue', [...props.modelValue, user.id])
  searchQuery.value = ''
  searchResults.value = []
  dropdownVisible.value = false
}

function removeUser(id: number) {
  emit('update:modelValue', props.modelValue.filter(value => value !== id))
}

function handleDocumentClick(event: MouseEvent) {
  const target = event.target as Node
  if (!(target instanceof Element) || !target.closest('[data-test="request-audit-excluded-user-picker"]')) dropdownVisible.value = false
}

onMounted(() => document.addEventListener('click', handleDocumentClick))
onBeforeUnmount(() => {
  if (searchTimer) clearTimeout(searchTimer)
  document.removeEventListener('click', handleDocumentClick)
})
</script>
