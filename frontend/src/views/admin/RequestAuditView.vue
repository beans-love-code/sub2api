<template>
  <AppLayout>
    <div class="space-y-6 pb-12">
      <header class="flex flex-col gap-4 lg:flex-row lg:items-start lg:justify-between">
        <div class="flex min-w-0 items-start gap-3">
          <div class="flex h-10 w-10 shrink-0 items-center justify-center rounded-lg bg-primary-50 text-primary-600 dark:bg-primary-900/20 dark:text-primary-300">
            <Icon name="shield" size="md" />
          </div>
          <div class="min-w-0">
            <div class="flex flex-wrap items-center gap-2">
              <h1 class="text-2xl font-semibold text-gray-900 dark:text-white">{{ t('admin.requestAudit.title') }}</h1>
              <span class="inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-medium" :class="status.started ? 'bg-emerald-50 text-emerald-700 dark:bg-emerald-900/20 dark:text-emerald-300' : 'bg-gray-100 text-gray-600 dark:bg-dark-700 dark:text-gray-300'">
                <span class="h-1.5 w-1.5 rounded-full" :class="status.started ? 'bg-emerald-500' : 'bg-gray-400'"></span>
                {{ status.started ? t('admin.requestAudit.status.running') : t('admin.requestAudit.status.stopped') }}
              </span>
            </div>
            <p class="mt-1 max-w-3xl text-sm text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.description') }}</p>
          </div>
        </div>
        <div class="flex flex-wrap items-center gap-2">
          <button type="button" class="btn btn-primary inline-flex items-center gap-2" data-test="request-audit-open-settings" :disabled="!configLoaded || loading" @click="openSettings">
            <Icon name="cog" size="sm" />
            {{ t('admin.requestAudit.openSettings') }}
          </button>
          <button type="button" class="btn btn-secondary inline-flex items-center gap-2" data-test="request-audit-open-export" @click="exportVisible = true">
            <Icon name="download" size="sm" />
            {{ t('admin.requestAudit.export') }}
          </button>
          <button type="button" class="btn btn-secondary inline-flex items-center gap-2" :disabled="loading" @click="loadAll">
            <Icon name="refresh" size="sm" :class="loading ? 'animate-spin' : ''" />
            {{ t('admin.requestAudit.refresh') }}
          </button>
          <button type="button" class="btn btn-secondary inline-flex items-center gap-2" :disabled="reindexing" @click="reindexLocal">
            <Icon name="database" size="sm" />
            {{ reindexing ? t('admin.requestAudit.reindexing') : t('admin.requestAudit.reindex') }}
          </button>
        </div>
      </header>

      <div v-if="loadError" class="rounded-lg border border-red-200 bg-red-50 px-4 py-3 text-sm text-red-700 dark:border-red-900/50 dark:bg-red-900/20 dark:text-red-300">
        {{ loadError }}
      </div>

      <div class="grid grid-cols-2 gap-3 lg:grid-cols-5">
        <div v-for="metric in metricCards" :key="metric.label" data-test="request-audit-metric" :title="metric.hint" class="rounded-lg border border-gray-100 bg-white px-4 py-3 shadow-sm dark:border-dark-700 dark:bg-dark-800">
          <p class="truncate text-xs font-medium text-gray-500 dark:text-gray-400">{{ metric.label }}</p>
          <p class="mt-1 truncate text-xl font-semibold text-gray-900 dark:text-white">{{ metric.value }}</p>
          <p v-if="metric.meta" class="mt-0.5 truncate text-xs text-gray-400">{{ metric.meta }}</p>
        </div>
      </div>

      <section class="card overflow-hidden" data-test="request-audit-processing-pipeline">
        <div class="flex flex-wrap items-start justify-between gap-3 border-b border-gray-100 px-5 py-4 dark:border-dark-700">
          <div>
            <h2 class="text-base font-semibold text-gray-900 dark:text-white">{{ t('admin.requestAudit.processingPipeline') }}</h2>
            <p class="mt-1 text-xs text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.processingPipelineHint') }}</p>
          </div>
          <span class="inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-medium" :class="healthBadgeClass">
            <span class="h-1.5 w-1.5 rounded-full" :class="healthDotClass"></span>
            {{ healthLabel }}
          </span>
        </div>
        <div class="grid grid-cols-2 gap-px bg-gray-100 dark:bg-dark-700 sm:grid-cols-4">
          <div class="bg-white px-5 py-4 dark:bg-dark-800">
            <p class="text-xs text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.pending') }}</p>
            <p class="mt-1 text-lg font-semibold text-gray-900 dark:text-white">{{ spoolState.pending }}</p>
            <p class="mt-1 text-xs text-gray-400">{{ oldestPendingLabel }}</p>
          </div>
          <div v-for="item in spoolStateCards" :key="item.key" class="bg-white px-5 py-4 dark:bg-dark-800">
            <p class="text-xs text-gray-500 dark:text-gray-400">{{ item.label }}</p>
            <p class="mt-1 text-lg font-semibold text-gray-900 dark:text-white">{{ item.value }}</p>
          </div>
        </div>
        <div class="grid grid-cols-1 gap-px border-t border-gray-100 bg-gray-100 dark:border-dark-700 dark:bg-dark-700 sm:grid-cols-3">
          <div v-for="item in rateCards" :key="item.key" class="bg-white px-5 py-3 dark:bg-dark-800">
            <p class="text-xs text-gray-500 dark:text-gray-400">{{ item.label }}</p>
            <p class="mt-1 text-sm font-semibold text-gray-900 dark:text-white">{{ item.value }}</p>
          </div>
        </div>
        <div v-if="status.last_error" class="border-t border-red-100 bg-red-50 px-5 py-3 text-xs text-red-700 dark:border-red-900/40 dark:bg-red-900/20 dark:text-red-300">
          <span class="font-medium">{{ t('admin.requestAudit.lastError') }}:</span> {{ status.last_error }}
          <span v-if="status.last_error_at" class="ml-2 opacity-75">{{ formatDate(status.last_error_at) }}</span>
        </div>
      </section>

      <div class="grid grid-cols-1 gap-4 xl:grid-cols-[minmax(0,1.15fr)_minmax(0,0.85fr)]">
        <section class="card overflow-hidden">
          <div class="flex flex-wrap items-start justify-between gap-3 border-b border-gray-100 px-5 py-4 dark:border-dark-700">
            <div>
              <h2 class="text-base font-semibold text-gray-900 dark:text-white">{{ t('admin.requestAudit.configurationSummary') }}</h2>
              <p class="mt-1 text-xs text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.configurationSummaryHint') }}</p>
            </div>
            <button type="button" class="btn btn-secondary btn-sm inline-flex items-center gap-1.5" :disabled="!configLoaded || loading" @click="openSettings">
              <Icon name="cog" size="xs" />
              {{ t('admin.requestAudit.editConfiguration') }}
            </button>
          </div>
          <div v-if="configLoaded" class="grid grid-cols-2 gap-px bg-gray-100 dark:bg-dark-700 sm:grid-cols-4">
            <div v-for="item in configurationCards" :key="item.label" class="bg-white px-5 py-4 dark:bg-dark-800">
              <p class="text-xs text-gray-500 dark:text-gray-400">{{ item.label }}</p>
              <p class="mt-1 truncate text-sm font-semibold text-gray-900 dark:text-white" :title="String(item.value)">{{ item.value }}</p>
            </div>
          </div>
          <div v-else data-test="request-audit-config-unavailable" class="flex items-center gap-2 bg-white px-5 py-5 text-sm text-gray-500 dark:bg-dark-800 dark:text-gray-400">
            <Icon name="infoCircle" size="sm" class="shrink-0" />
            {{ t('admin.requestAudit.configUnavailable') }}
          </div>
        </section>

        <section class="card overflow-hidden">
          <div class="border-b border-gray-100 px-5 py-4 dark:border-dark-700">
            <h2 class="text-base font-semibold text-gray-900 dark:text-white">{{ t('admin.requestAudit.runtime') }}</h2>
            <p class="mt-1 text-xs text-gray-500 dark:text-gray-400">
              {{ configLoaded ? t('admin.requestAudit.staticConfig') + ' v' + runtimeDraft.version : t('admin.requestAudit.configUnavailable') }}
            </p>
          </div>
          <div class="grid grid-cols-2 gap-px bg-gray-100 dark:bg-dark-700 sm:grid-cols-4">
            <div v-for="item in runtimeCards" :key="item.label" class="bg-white px-4 py-4 dark:bg-dark-800">
              <p class="text-xs text-gray-500 dark:text-gray-400">{{ item.label }}</p>
              <p class="mt-1 truncate text-lg font-semibold text-gray-900 dark:text-white">{{ item.value }}</p>
            </div>
          </div>
          <div v-if="status.last_error" class="m-4 rounded-lg bg-red-50 px-3 py-2 text-xs text-red-700 dark:bg-red-900/20 dark:text-red-300">
            <span class="font-medium">{{ t('admin.requestAudit.lastError') }}:</span> {{ status.last_error }}
          </div>
        </section>
      </div>

      <section v-if="exportTask" class="card px-5 py-4" data-test="request-audit-export-summary">
        <div class="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
          <button type="button" class="min-w-0 text-left" @click="exportVisible = true">
            <p class="truncate text-sm font-semibold text-gray-900 dark:text-white">
              {{ t('admin.requestAudit.exportTask') }} #{{ exportTask.id }} · {{ exportStatusLabel(exportTask.status) }}
            </p>
            <p class="mt-1 text-xs text-gray-500 dark:text-gray-400">
              {{ exportTask.processed_files }} / {{ exportTask.total_files }} · {{ formatAuditBytes(exportTask.processed_bytes) }} / {{ formatAuditBytes(exportTask.total_bytes) }}
            </p>
          </button>
          <div class="flex items-center gap-3">
            <div class="h-2 w-40 overflow-hidden rounded-full bg-gray-200 dark:bg-dark-700">
              <div class="h-full rounded-full bg-primary-600 transition-all" :style="{ width: exportProgress + '%' }"></div>
            </div>
            <span class="w-10 text-right text-xs font-medium text-gray-600 dark:text-gray-300">{{ exportProgress }}%</span>
          </div>
        </div>
      </section>

      <section class="card p-5">
        <div class="flex flex-col gap-4">
          <div class="flex flex-wrap items-start justify-between gap-3">
            <div>
              <h2 class="text-base font-semibold text-gray-900 dark:text-white">{{ t('admin.requestAudit.filters') }}</h2>
              <p class="mt-1 text-sm text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.selected', { count: selectedIds.size }) }}</p>
            </div>
            <div class="flex flex-wrap gap-2">
              <button type="button" class="btn btn-danger btn-sm" :disabled="selectedIds.size === 0" @click="confirmSelectedDelete">{{ t('admin.requestAudit.deleteSelected') }}</button>
              <button type="button" class="btn btn-danger btn-sm" :disabled="loadingFiles" @click="confirmFilterDelete">{{ t('admin.requestAudit.deleteByFilter') }}</button>
            </div>
          </div>

          <div class="grid grid-cols-1 gap-3 sm:grid-cols-2 xl:grid-cols-4">
            <div>
              <label class="input-label">{{ t('admin.requestAudit.protocol') }}</label>
              <select v-model="filterForm.protocol" class="input w-full">
                <option value="">{{ t('admin.requestAudit.allProtocols') }}</option>
                <option value="openai">OpenAI</option>
                <option value="anthropic">Anthropic</option>
                <option value="gemini">Gemini</option>
              </select>
            </div>
            <div>
              <label class="input-label">{{ t('admin.requestAudit.model') }}</label>
              <select v-model="filterForm.requested_model" class="input w-full">
                <option value="">{{ t('admin.requestAudit.allModels') }}</option>
                <option v-for="model in modelFilterOptions" :key="model" :value="model">{{ model }}</option>
              </select>
            </div>
            <div>
              <label class="input-label">{{ t('admin.requestAudit.createdFrom') }}</label>
              <input v-model="filterForm.created_from" type="datetime-local" class="input w-full" />
            </div>
            <div>
              <label class="input-label">{{ t('admin.requestAudit.createdTo') }}</label>
              <input v-model="filterForm.created_to" type="datetime-local" class="input w-full" />
            </div>
          </div>

          <div v-if="activeFilterChips.length" class="flex flex-wrap items-center gap-2" data-test="request-audit-active-filters">
            <span class="text-xs font-medium text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.activeFilters') }}</span>
            <span v-for="chip in activeFilterChips" :key="chip.key" class="inline-flex max-w-full items-center rounded-full bg-gray-100 px-2.5 py-1 text-xs text-gray-700 dark:bg-dark-700 dark:text-gray-200">
              <span class="max-w-64 truncate">{{ chip.label }}: {{ chip.value }}</span>
            </span>
          </div>

          <div class="flex flex-wrap justify-end gap-2">
            <button type="button" class="btn btn-secondary inline-flex items-center gap-2" data-test="request-audit-open-more-filters" @click="openAdvancedFilters">
              <Icon name="filter" size="sm" />
              {{ t('admin.requestAudit.moreFilters') }}
              <span v-if="advancedFilterCount" class="rounded-full bg-primary-100 px-1.5 py-0.5 text-xs font-semibold text-primary-700 dark:bg-primary-900/30 dark:text-primary-300">{{ advancedFilterCount }}</span>
            </button>
            <button type="button" class="btn btn-secondary" :disabled="loadingFiles" @click="resetFilters">{{ t('admin.requestAudit.reset') }}</button>
            <button type="button" class="btn btn-primary" :disabled="loadingFiles" @click="applyFilters">{{ t('admin.requestAudit.apply') }}</button>
          </div>
        </div>
      </section>

      <section class="card overflow-hidden">
        <div class="flex flex-wrap items-center justify-between gap-3 border-b border-gray-100 px-5 py-4 dark:border-dark-700">
          <div>
            <h2 class="text-base font-semibold text-gray-900 dark:text-white">{{ t('admin.requestAudit.storage') }}</h2>
            <p class="mt-1 text-sm text-gray-500 dark:text-gray-400">{{ summary.count }} {{ t('admin.requestAudit.records') }} · {{ formatAuditBytes(summary.bytes) }}</p>
          </div>
          <Pagination v-if="total > 0" :total="total" :page="page" :page-size="pageSize" @update:page="changePage" @update:pageSize="changePageSize" />
        </div>
        <div class="overflow-x-auto">
          <table class="w-full min-w-[1050px] divide-y divide-gray-200 dark:divide-dark-700">
            <thead class="bg-gray-50 dark:bg-dark-800">
              <tr>
                <th class="w-12 px-4 py-3 text-center">
                  <input type="checkbox" :checked="allVisibleSelected" class="h-4 w-4 rounded border-gray-300 text-primary-600" :aria-label="t('admin.requestAudit.selectVisibleRecords')" @change="toggleAll(($event.target as HTMLInputElement).checked)" />
                </th>
                <th v-for="head in tableHeaders" :key="head" class="px-4 py-3 text-left text-xs font-medium uppercase text-gray-500 dark:text-dark-400">{{ head }}</th>
              </tr>
            </thead>
            <tbody class="divide-y divide-gray-200 bg-white dark:divide-dark-700 dark:bg-dark-900">
              <tr v-if="loadingFiles"><td colspan="10" class="px-6 py-14 text-center text-sm text-gray-500">{{ t('common.loading') }}</td></tr>
              <tr v-else-if="files.length === 0"><td colspan="10" class="px-6 py-14 text-center text-sm text-gray-500 dark:text-gray-400">{{ t('empty.noData') }}</td></tr>
              <tr v-for="file in files" v-else :key="file.id" class="transition-colors hover:bg-gray-50 dark:hover:bg-dark-800/70">
                <td class="px-4 py-3 text-center">
                  <input type="checkbox" :checked="selectedIds.has(file.id)" class="h-4 w-4 rounded border-gray-300 text-primary-600" @change="toggleFile(file.id, ($event.target as HTMLInputElement).checked)" />
                </td>
                <td class="px-4 py-3 font-mono text-xs text-gray-500">#{{ file.id }}</td>
                <td class="max-w-[260px] px-4 py-3">
                  <div class="truncate font-mono text-sm text-gray-800 dark:text-gray-200" :title="file.request_id">{{ file.request_id }}</div>
                  <div class="mt-1 truncate text-xs text-gray-400">{{ file.session_id || '—' }}</div>
                </td>
                <td class="px-4 py-3">
                  <div class="font-medium text-gray-800 dark:text-gray-200">{{ file.protocol }}</div>
                  <div class="mt-1 max-w-[190px] truncate text-xs text-gray-500" :title="file.requested_model">{{ file.requested_model || '—' }}</div>
                </td>
                <td class="px-4 py-3">
                  <div class="text-sm text-gray-800 dark:text-gray-200">{{ file.user_id }} / {{ file.api_key_id }}</div>
                  <div class="mt-1 text-xs text-gray-400">{{ file.group_id ?? '—' }}</div>
                </td>
                <td class="px-4 py-3">
                  <span class="inline-flex items-center gap-1.5 rounded-full px-2 py-1 text-xs font-medium" :class="file.complete ? 'bg-emerald-50 text-emerald-700 dark:bg-emerald-900/20 dark:text-emerald-300' : 'bg-amber-50 text-amber-700 dark:bg-amber-900/20 dark:text-amber-300'">
                    <span class="h-1.5 w-1.5 rounded-full" :class="file.complete ? 'bg-emerald-500' : 'bg-amber-500'"></span>
                    {{ file.complete ? t('admin.requestAudit.table.complete') : t('admin.requestAudit.table.incomplete') }} · {{ file.status_code }}
                  </span>
                </td>
                <td class="whitespace-nowrap px-4 py-3 text-sm text-gray-600 dark:text-gray-300">{{ formatAuditBytes(file.file_size) }}</td>
                <td class="whitespace-nowrap px-4 py-3 text-sm text-gray-600 dark:text-gray-300">{{ formatDate(file.created_at) }}</td>
                <td class="max-w-[150px] px-4 py-3">
                  <div class="truncate text-sm text-gray-700 dark:text-gray-300" :title="file.node_id">{{ file.node_name || file.node_id }}</div>
                  <div class="mt-1 truncate text-xs text-gray-400">{{ file.node_ip || '—' }}</div>
                </td>
                <td class="whitespace-nowrap px-4 py-3">
                  <button type="button" class="mr-3 inline-flex items-center gap-1 text-sm font-medium text-primary-600 hover:text-primary-700 dark:text-primary-400" @click="openDetail(file.id)">
                    <Icon name="eye" size="sm" />{{ t('admin.requestAudit.table.detail') }}
                  </button>
                  <button type="button" class="text-sm font-medium text-red-600 hover:text-red-700 dark:text-red-400" @click="confirmSingleDelete(file.id)">{{ t('admin.requestAudit.table.delete') }}</button>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
        <div v-if="total > 0" class="flex justify-end border-t border-gray-100 px-5 py-4 dark:border-dark-700">
          <Pagination :total="total" :page="page" :page-size="pageSize" @update:page="changePage" @update:pageSize="changePageSize" />
        </div>
      </section>
    </div>

    <BaseDialog :show="settingsVisible" :title="t('admin.requestAudit.settingsTitle')" width="wide" @close="closeSettings">
      <div class="space-y-6" data-test="request-audit-settings-dialog">
        <section class="space-y-3">
          <div>
            <h3 class="text-sm font-semibold text-gray-900 dark:text-white">{{ t('admin.requestAudit.capturePolicy') }}</h3>
            <p class="mt-1 text-xs text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.capturePolicyHint') }}</p>
          </div>
          <label class="flex items-center justify-between gap-4 rounded-lg border border-gray-200 px-4 py-3 dark:border-dark-600">
            <span>
              <span class="block text-sm font-medium text-gray-800 dark:text-gray-100">{{ t('admin.requestAudit.enabled') }}</span>
              <span class="mt-0.5 block text-xs text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.enabledHint') }}</span>
            </span>
            <input v-model="settingsDraft.capture_enabled" data-test="request-audit-setting-capture" type="checkbox" class="h-4 w-4 shrink-0 rounded border-gray-300 text-primary-600 focus:ring-primary-500 dark:border-dark-600 dark:bg-dark-800" />
          </label>
          <div class="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <label class="flex items-center gap-3 rounded-lg border border-gray-200 px-4 py-3 text-sm text-gray-700 dark:border-dark-600 dark:text-gray-200">
              <input v-model="settingsDraft.capture_upstream_requests" type="checkbox" class="h-4 w-4 rounded border-gray-300 text-primary-600 focus:ring-primary-500 dark:border-dark-600 dark:bg-dark-800" />
              {{ t('admin.requestAudit.captureUpstream') }}
            </label>
            <label class="flex items-center gap-3 rounded-lg border border-gray-200 px-4 py-3 text-sm text-gray-700 dark:border-dark-600 dark:text-gray-200">
              <input v-model="settingsDraft.capture_stream_events" type="checkbox" class="h-4 w-4 rounded border-gray-300 text-primary-600 focus:ring-primary-500 dark:border-dark-600 dark:bg-dark-800" />
              {{ t('admin.requestAudit.captureStream') }}
            </label>
          </div>
        </section>

        <section class="border-t border-gray-100 pt-6 dark:border-dark-700">
          <RequestAuditModelPicker
            v-model="settingsDraft.model_allowlist"
            v-model:mode="settingsModelMode"
            :groups="modelGroups"
            :invalid="settingsModelInvalid"
          />
          <p v-if="settingsModelInvalid" data-test="request-audit-model-invalid" class="sr-only">{{ t('admin.requestAudit.modelsRequired') }}</p>
        </section>

        <section class="border-t border-gray-100 pt-6 dark:border-dark-700">
          <RequestAuditExcludedUserPicker v-model="settingsDraft.excluded_user_ids" :disabled="saving" />
        </section>

        <section class="border-t border-gray-100 pt-6 dark:border-dark-700">
          <div class="max-w-xs">
            <label class="input-label">{{ t('admin.requestAudit.retentionDays') }}</label>
            <input v-model.number="settingsDraft.retention_days" type="number" min="0" max="3650" class="input w-full" />
            <p class="mt-1.5 text-xs text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.retentionDaysHint') }}</p>
          </div>
        </section>
      </div>
      <template #footer>
        <div class="flex w-full justify-end gap-3">
          <button type="button" class="btn btn-secondary" data-test="request-audit-settings-cancel" :disabled="saving" @click="closeSettings">{{ t('common.cancel') }}</button>
          <button type="button" class="btn btn-primary" data-test="request-audit-settings-save" :disabled="saving || settingsModelInvalid || !configLoaded" @click="saveConfig">
            {{ saving ? t('admin.requestAudit.saving') : t('admin.requestAudit.save') }}
          </button>
        </div>
      </template>
    </BaseDialog>

    <BaseDialog :show="filtersVisible" :title="t('admin.requestAudit.moreFiltersTitle')" width="wide" @close="closeAdvancedFilters">
      <div class="grid grid-cols-1 gap-4 sm:grid-cols-2">
        <div><label class="input-label">{{ t('admin.requestAudit.userId') }}</label><input v-model="advancedFilterDraft.user_id" inputmode="numeric" class="input w-full" /></div>
        <div><label class="input-label">{{ t('admin.requestAudit.apiKeyId') }}</label><input v-model="advancedFilterDraft.api_key_id" inputmode="numeric" class="input w-full" /></div>
        <div><label class="input-label">{{ t('admin.requestAudit.groupId') }}</label><input v-model="advancedFilterDraft.group_id" inputmode="numeric" class="input w-full" /></div>
        <div><label class="input-label">{{ t('admin.requestAudit.requestId') }}</label><input v-model.trim="advancedFilterDraft.request_id" class="input w-full" /></div>
        <div><label class="input-label">{{ t('admin.requestAudit.sessionId') }}</label><input v-model.trim="advancedFilterDraft.session_id" class="input w-full" /></div>
        <div><label class="input-label">{{ t('admin.requestAudit.nodeId') }}</label><input v-model.trim="advancedFilterDraft.node_id" class="input w-full" /></div>
      </div>
      <template #footer>
        <div data-test="request-audit-filter-footer" class="flex w-full flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
          <button type="button" class="btn btn-secondary w-full sm:w-auto" @click="resetAdvancedFilters">{{ t('admin.requestAudit.clearAdvancedFilters') }}</button>
          <div data-test="request-audit-filter-footer-actions" class="grid w-full grid-cols-2 gap-3 sm:flex sm:w-auto">
            <button type="button" class="btn btn-secondary w-full sm:w-auto" @click="closeAdvancedFilters">{{ t('common.cancel') }}</button>
            <button type="button" class="btn btn-primary w-full sm:w-auto" @click="applyAdvancedFilters">{{ t('admin.requestAudit.apply') }}</button>
          </div>
        </div>
      </template>
    </BaseDialog>

    <BaseDialog :show="exportVisible" :title="t('admin.requestAudit.exportDialogTitle')" width="wide" @close="exportVisible = false">
      <div class="space-y-5">
        <div class="rounded-lg border border-gray-200 p-4 dark:border-dark-600">
          <div class="flex flex-col gap-3 sm:flex-row sm:items-end sm:justify-between">
            <div class="w-full sm:max-w-sm">
              <label class="input-label">{{ t('admin.requestAudit.exportTargetBytes') }}</label>
              <input v-model.number="exportTargetBytes" type="number" min="1048576" class="input w-full" />
              <p class="mt-1.5 text-xs text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.exportTargetHint') }}</p>
            </div>
            <button type="button" class="btn btn-primary shrink-0" :disabled="exporting" @click="createExportTask">
              {{ exporting ? t('common.loading') : t('admin.requestAudit.createExport') }}
            </button>
          </div>
        </div>

        <div v-if="exportTask" class="rounded-lg border border-gray-200 bg-gray-50 p-4 dark:border-dark-700 dark:bg-dark-900">
          <div class="flex flex-wrap items-center justify-between gap-3">
            <div>
              <p class="font-mono text-sm font-semibold text-gray-900 dark:text-white">#{{ exportTask.id }} · {{ exportStatusLabel(exportTask.status) }}</p>
              <p class="mt-1 text-xs text-gray-500 dark:text-gray-400">{{ exportTask.processed_files }} / {{ exportTask.total_files }} · {{ formatAuditBytes(exportTask.processed_bytes) }} / {{ formatAuditBytes(exportTask.total_bytes) }}</p>
            </div>
            <div class="flex flex-wrap gap-2">
              <button v-if="['queued', 'running'].includes(exportTask.status)" type="button" class="btn btn-secondary btn-sm" @click="cancelExportTask">{{ t('admin.requestAudit.cancel') }}</button>
              <button v-else-if="['failed', 'interrupted', 'canceled'].includes(exportTask.status)" type="button" class="btn btn-secondary btn-sm" @click="retryExportTask">{{ t('admin.requestAudit.retry') }}</button>
            </div>
          </div>
          <div class="mt-3 h-2 overflow-hidden rounded-full bg-gray-200 dark:bg-dark-700">
            <div class="h-full rounded-full bg-primary-600 transition-all" :style="{ width: exportProgress + '%' }"></div>
          </div>
          <div v-if="exportChunks.length" class="mt-4 space-y-2">
            <p class="text-xs font-semibold uppercase text-gray-500">{{ t('admin.requestAudit.exportChunks') }}</p>
            <div v-for="chunk in exportChunks" :key="chunk.id" class="flex flex-wrap items-center justify-between gap-2 rounded border border-gray-200 bg-white px-3 py-2 text-sm dark:border-dark-700 dark:bg-dark-800">
              <span class="font-mono text-xs">#{{ chunk.chunk_no }} · {{ formatAuditBytes(chunk.file_size) }} · {{ chunk.file_count }} {{ t('admin.requestAudit.files') }}</span>
              <button type="button" class="btn btn-secondary btn-xs inline-flex items-center gap-1" @click="downloadChunk(chunk.chunk_no)">
                <Icon name="download" size="xs" />{{ t('admin.requestAudit.download') }}
              </button>
            </div>
          </div>
        </div>
        <p v-else class="rounded-lg border border-dashed border-gray-200 px-4 py-8 text-center text-sm text-gray-500 dark:border-dark-600 dark:text-gray-400">{{ t('admin.requestAudit.noExport') }}</p>
      </div>
    </BaseDialog>

    <BaseDialog :show="detailVisible" :title="t('admin.requestAudit.detail.title')" width="extra-wide" :close-on-click-outside="true" @close="closeDetail">
      <div v-if="detailLoading" class="flex items-center justify-center py-16"><div class="h-8 w-8 animate-spin rounded-full border-b-2 border-primary-600"></div></div>
      <div v-else-if="detail" class="space-y-5">
        <div class="grid grid-cols-2 gap-3 md:grid-cols-4">
          <div v-for="item in detailFacts" :key="item.label" class="rounded-lg bg-gray-50 p-3 dark:bg-dark-900">
            <p class="text-xs text-gray-500 dark:text-gray-400">{{ item.label }}</p>
            <p class="mt-1 break-all text-sm font-medium text-gray-900 dark:text-white">{{ item.value }}</p>
          </div>
        </div>
        <div class="rounded-lg border border-gray-200 dark:border-dark-700">
          <div class="flex flex-wrap items-center justify-between gap-2 border-b border-gray-200 px-4 py-3 dark:border-dark-700">
            <h3 class="text-sm font-semibold text-gray-900 dark:text-white">{{ t('admin.requestAudit.detail.index') }}</h3>
            <span class="text-xs text-gray-500">{{ t('admin.requestAudit.detail.sha256') }}: {{ detail.index.sha256 }}</span>
          </div>
          <pre class="max-h-72 overflow-auto p-4 text-xs text-gray-700 dark:text-gray-300">{{ prettyJson(detail.index) }}</pre>
        </div>
        <div class="rounded-lg border border-gray-200 dark:border-dark-700">
          <div class="border-b border-gray-200 px-4 py-3 dark:border-dark-700"><h3 class="text-sm font-semibold text-gray-900 dark:text-white">{{ t('admin.requestAudit.detail.record') }}</h3></div>
          <pre class="max-h-[55vh] overflow-auto p-4 text-xs leading-5 text-gray-700 dark:text-gray-300">{{ prettyJson(detail.record) }}</pre>
        </div>
      </div>
      <div v-else class="py-10 text-center text-sm text-gray-500 dark:text-gray-400">{{ t('admin.requestAudit.detail.unavailable') }}</div>
    </BaseDialog>

    <ConfirmDialog :show="confirmVisible" :title="t('admin.requestAudit.deleteByFilter')" :message="confirmMessage" :danger="true" :confirm-text="t('common.confirm')" @confirm="executePendingDelete" @cancel="confirmVisible = false">
      <div v-if="pendingDelete === 'filter' && !hasActiveFilter" class="mt-3 space-y-2">
        <p class="text-xs text-red-600 dark:text-red-400">{{ t('admin.requestAudit.allFilterConfirm') }}</p>
        <input v-model="allConfirmInput" class="input w-full font-mono" :placeholder="t('admin.requestAudit.allFilterConfirmation')" />
      </div>
    </ConfirmDialog>
    <TotpStepUpDialog :controller="stepUp" />
  </AppLayout>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import {
  adminAPI,
  type RequestAuditConfigResponse,
  type RequestAuditExportChunk,
  type RequestAuditExportTask,
  type RequestAuditFileDetail,
  type RequestAuditFileFilter,
  type RequestAuditFileIndex,
  type RequestAuditProcessingStatus,
  type RequestAuditProcessingRates,
  type RequestAuditSpoolState,
  type RequestAuditModelGroup,
  type RequestAuditRuntimeConfig,
} from '@/api/admin'
import AppLayout from '@/components/layout/AppLayout.vue'
import BaseDialog from '@/components/common/BaseDialog.vue'
import ConfirmDialog from '@/components/common/ConfirmDialog.vue'
import Pagination from '@/components/common/Pagination.vue'
import TotpStepUpDialog from '@/components/auth/TotpStepUpDialog.vue'
import Icon from '@/components/icons/Icon.vue'
import RequestAuditModelPicker from '@/components/admin/request-audit/RequestAuditModelPicker.vue'
import RequestAuditExcludedUserPicker from '@/components/admin/request-audit/RequestAuditExcludedUserPicker.vue'
import { useStepUp, isStepUpBlocked, isStepUpCancelled, stepUpBlockReason } from '@/composables/useStepUp'
import { useAppStore } from '@/stores'
import { formatAuditBytes } from './requestAuditUtils'

type ModelSelectionMode = 'all' | 'selected'
type RequestAuditFilterDraft = {
  protocol: string
  requested_model: string
  user_id: string
  api_key_id: string
  group_id: string
  request_id: string
  session_id: string
  node_id: string
  created_from: string
  created_to: string
}
type AdvancedFilterDraft = Pick<RequestAuditFilterDraft, 'user_id' | 'api_key_id' | 'group_id' | 'request_id' | 'session_id' | 'node_id'>
type LoadRecordsOptions = {
  filter?: RequestAuditFileFilter
  page?: number
  pageSize?: number
  commitFilter?: boolean
  showError?: boolean
}

const { t, locale } = useI18n()
const appStore = useAppStore()
const stepUp = useStepUp()

const emptyRuntime: RequestAuditRuntimeConfig = {
  version: 0,
  capture_enabled: false,
  model_allowlist: [],
  excluded_user_ids: [],
  capture_upstream_requests: false,
  capture_stream_events: false,
  retention_days: 0,
}

const loading = ref(false)
const loadingFiles = ref(false)
const saving = ref(false)
const reindexing = ref(false)
const loadError = ref('')
const configLoaded = ref(false)
const config = ref<RequestAuditConfigResponse | null>(null)
const status = ref<RequestAuditProcessingStatus>({
  enabled: false,
  started: false,
  queue_depth: 0,
  active_recorders: 0,
  spool: { active_recorders: 0, queue_depth: 0, incoming_total: 0, completed_total: 0, finalized: 0, failed: 0, truncated: 0, dropped: 0, deferred: 0 },
})
const runtimeDraft = ref<RequestAuditRuntimeConfig>(cloneRuntime(emptyRuntime))
const settingsDraft = ref<RequestAuditRuntimeConfig>(cloneRuntime(emptyRuntime))
const settingsVisible = ref(false)
const settingsModelMode = ref<ModelSelectionMode>('all')
const filtersVisible = ref(false)
const exportVisible = ref(false)
const modelGroups = ref<RequestAuditModelGroup[]>([])
const summary = ref({ count: 0, bytes: 0 })
const files = ref<RequestAuditFileIndex[]>([])
const total = ref(0)
const page = ref(1)
const pageSize = ref(20)
const selectedIds = ref<Set<number>>(new Set())
const filterForm = reactive<RequestAuditFilterDraft>({
  protocol: '',
  requested_model: '',
  user_id: '',
  api_key_id: '',
  group_id: '',
  request_id: '',
  session_id: '',
  node_id: '',
  created_from: '',
  created_to: '',
})
const advancedFilterDraft = reactive<AdvancedFilterDraft>({
  user_id: '',
  api_key_id: '',
  group_id: '',
  request_id: '',
  session_id: '',
  node_id: '',
})
const appliedFilter = ref<RequestAuditFileFilter>({})
const exportTargetBytes = ref(64 * 1024 * 1024)
const exporting = ref(false)
const exportTask = ref<RequestAuditExportTask | null>(null)
const exportChunks = ref<RequestAuditExportChunk[]>([])
let exportTimer: ReturnType<typeof setInterval> | null = null
let statusTimer: ReturnType<typeof setInterval> | null = null
let recordsRequestId = 0

const tableHeaders = computed(() => [
  t('admin.requestAudit.table.id'),
  t('admin.requestAudit.table.request'),
  t('admin.requestAudit.table.route'),
  t('admin.requestAudit.table.identity'),
  t('admin.requestAudit.table.result'),
  t('admin.requestAudit.table.size'),
  t('admin.requestAudit.table.createdAt'),
  t('admin.requestAudit.table.node'),
  t('admin.requestAudit.table.actions'),
])
const emptySpoolState: RequestAuditSpoolState = {
  open: 0,
  stale_open: 0,
  ready: 0,
  processing: 0,
  failed: 0,
  quarantine: 0,
  pending: 0,
  oldest_pending_age_seconds: 0,
}
const emptyRates: RequestAuditProcessingRates = {
  ready: false,
  window_seconds: 0,
  incoming_per_second: 0,
  completion_per_second: 0,
  net_per_second: 0,
}
const metricCards = computed(() => [
  { label: t('admin.requestAudit.storageMetric'), hint: t('admin.requestAudit.storageMetricHint'), value: formatAuditBytes(summary.value.bytes), meta: summary.value.count + ' ' + t('admin.requestAudit.records') },
  { label: t('admin.requestAudit.queueMetric'), hint: t('admin.requestAudit.queueMetricHint'), value: status.value.queue_depth },
  { label: t('admin.requestAudit.activeRecordersMetric'), hint: t('admin.requestAudit.activeRecordersMetricHint'), value: status.value.active_recorders },
  { label: t('admin.requestAudit.finalizedMetric'), hint: t('admin.requestAudit.finalizedMetricHint'), value: status.value.spool.finalized },
  { label: t('admin.requestAudit.failedMetric'), hint: t('admin.requestAudit.failedMetricHint'), value: status.value.spool.failed, meta: status.value.spool.dropped + ' ' + t('admin.requestAudit.dropped') },
])
const spoolState = computed<RequestAuditSpoolState>(() => ({ ...emptySpoolState, ...(status.value.spool_state || {}) }))
const processingRates = computed<RequestAuditProcessingRates>(() => ({ ...emptyRates, ...(status.value.rates || {}) }))
const healthState = computed(() => status.value.health?.state || (spoolState.value.pending > 0 ? 'catching_up' : 'caught_up'))
const healthLabel = computed(() => t('admin.requestAudit.health.' + healthState.value))
const healthBadgeClass = computed(() => healthState.value === 'caught_up'
  ? 'bg-emerald-50 text-emerald-700 dark:bg-emerald-900/20 dark:text-emerald-300'
  : healthState.value === 'blocked' || healthState.value === 'cannot_catch_up'
    ? 'bg-red-50 text-red-700 dark:bg-red-900/20 dark:text-red-300'
    : 'bg-amber-50 text-amber-700 dark:bg-amber-900/20 dark:text-amber-300')
const healthDotClass = computed(() => healthState.value === 'caught_up' ? 'bg-emerald-500' : healthState.value === 'blocked' || healthState.value === 'cannot_catch_up' ? 'bg-red-500' : 'bg-amber-500')
const oldestPendingLabel = computed(() => spoolState.value.oldest_pending_age_seconds > 0
  ? t('admin.requestAudit.oldestPendingAge', { value: formatDuration(spoolState.value.oldest_pending_age_seconds) })
  : t('admin.requestAudit.noPendingAge'))
const spoolStateCards = computed(() => [
  { key: 'open', label: t('admin.requestAudit.open'), value: spoolState.value.open },
  { key: 'stale_open', label: t('admin.requestAudit.staleOpen'), value: spoolState.value.stale_open },
  { key: 'ready', label: t('admin.requestAudit.ready'), value: spoolState.value.ready },
  { key: 'processing', label: t('admin.requestAudit.processing'), value: spoolState.value.processing },
  { key: 'failed', label: t('admin.requestAudit.failed'), value: spoolState.value.failed },
  { key: 'quarantine', label: t('admin.requestAudit.quarantine'), value: spoolState.value.quarantine },
  { key: 'deferred', label: t('admin.requestAudit.deferred'), value: status.value.spool.deferred },
])
const rateCards = computed(() => [
  { key: 'incoming', label: t('admin.requestAudit.incomingRate'), value: formatRate(processingRates.value.incoming_per_second) },
  { key: 'completion', label: t('admin.requestAudit.completionRate'), value: formatRate(processingRates.value.completion_per_second) },
  { key: 'net', label: t('admin.requestAudit.netRate'), value: formatRate(processingRates.value.net_per_second) },
])
const modelFilterOptions = computed(() => modelGroups.value.flatMap(group => group.models.map(model => model.value)))
const configurationCards = computed(() => [
  {
    label: t('admin.requestAudit.captureState'),
    value: runtimeDraft.value.capture_enabled ? t('admin.requestAudit.captureEnabled') : t('admin.requestAudit.captureDisabled'),
  },
  {
    label: t('admin.requestAudit.modelScope'),
    value: runtimeDraft.value.model_allowlist.length === 0
      ? t('admin.requestAudit.allModels')
      : t('admin.requestAudit.selectedModelsCount', { count: runtimeDraft.value.model_allowlist.length }),
  },
  {
    label: t('admin.requestAudit.excludedUsers'),
    value: t('admin.requestAudit.excludedUsersCount', { count: runtimeDraft.value.excluded_user_ids.length }),
  },
  {
    label: t('admin.requestAudit.retentionDays'),
    value: runtimeDraft.value.retention_days === 0
      ? t('admin.requestAudit.keepForever')
      : t('admin.requestAudit.daysValue', { count: runtimeDraft.value.retention_days }),
  },
])
const runtimeCards = computed(() => [
  { label: t('admin.requestAudit.queue'), value: status.value.queue_depth },
  { label: t('admin.requestAudit.activeRecorders'), value: status.value.active_recorders },
  { label: t('admin.requestAudit.truncated'), value: status.value.spool.truncated },
  { label: t('admin.requestAudit.dropped'), value: status.value.spool.dropped },
])
const settingsModelInvalid = computed(() => settingsModelMode.value === 'selected' && settingsDraft.value.model_allowlist.length === 0)
const allVisibleSelected = computed(() => files.value.length > 0 && files.value.every(file => selectedIds.value.has(file.id)))
const activeFilter = computed<RequestAuditFileFilter>(() => appliedFilter.value)
const activeFilterChips = computed(() => {
  const labels: Record<keyof RequestAuditFileFilter, string> = {
    protocol: t('admin.requestAudit.protocol'),
    requested_model: t('admin.requestAudit.model'),
    user_id: t('admin.requestAudit.userId'),
    api_key_id: t('admin.requestAudit.apiKeyId'),
    group_id: t('admin.requestAudit.groupId'),
    request_id: t('admin.requestAudit.requestId'),
    session_id: t('admin.requestAudit.sessionId'),
    node_id: t('admin.requestAudit.nodeId'),
    created_from: t('admin.requestAudit.createdFrom'),
    created_to: t('admin.requestAudit.createdTo'),
  }
  return Object.entries(activeFilter.value)
    .filter(([, value]) => value !== undefined && value !== '')
    .map(([key, value]) => ({ key, label: labels[key as keyof RequestAuditFileFilter], value: String(value) }))
})
const advancedFilterCount = computed(() => [
  activeFilter.value.user_id,
  activeFilter.value.api_key_id,
  activeFilter.value.group_id,
  activeFilter.value.request_id,
  activeFilter.value.session_id,
  activeFilter.value.node_id,
].filter(value => value !== undefined && value !== '').length)
const hasActiveFilter = computed(() => activeFilterChips.value.length > 0)
const confirmVisible = ref(false)
const pendingDelete = ref<'selected' | 'filter' | 'single' | null>(null)
const pendingSingleId = ref<number | null>(null)
const allConfirmInput = ref('')
const confirmMessage = computed(() => pendingDelete.value === 'selected'
  ? t('admin.requestAudit.deleteSelectedConfirm', { count: selectedIds.value.size })
  : t('admin.requestAudit.deleteConfirm'))
const detailVisible = ref(false)
const detailLoading = ref(false)
const detail = ref<RequestAuditFileDetail | null>(null)
const exportProgress = computed(() => {
  const task = exportTask.value
  if (!task) return 0
  if (task.status === 'completed') return 100
  if (task.total_files <= 0) return task.status === 'running' ? 12 : 0
  return Math.min(99, Math.round((task.processed_files / task.total_files) * 100))
})
const detailFacts = computed(() => detail.value ? [
  { label: t('admin.requestAudit.table.request'), value: detail.value.index.request_id },
  { label: t('admin.requestAudit.table.route'), value: detail.value.index.protocol + ' / ' + detail.value.index.requested_model },
  { label: t('admin.requestAudit.table.identity'), value: detail.value.index.user_id + ' / ' + detail.value.index.api_key_id },
  { label: t('admin.requestAudit.table.createdAt'), value: formatDate(detail.value.index.created_at) },
] : [])

function cloneRuntime(runtime: RequestAuditRuntimeConfig): RequestAuditRuntimeConfig {
  return {
    ...runtime,
    model_allowlist: [...(runtime.model_allowlist || [])],
    excluded_user_ids: [...(runtime.excluded_user_ids || [])],
  }
}

function buildFilter(draft: RequestAuditFilterDraft): RequestAuditFileFilter {
  const filter: RequestAuditFileFilter = {}
  if (draft.protocol) filter.protocol = draft.protocol
  if (draft.requested_model) filter.requested_model = draft.requested_model
  const userID = positiveId(draft.user_id)
  const apiKeyID = positiveId(draft.api_key_id)
  const groupID = positiveId(draft.group_id)
  if (userID) filter.user_id = userID
  if (apiKeyID) filter.api_key_id = apiKeyID
  if (groupID) filter.group_id = groupID
  if (draft.request_id) filter.request_id = draft.request_id
  if (draft.session_id) filter.session_id = draft.session_id
  if (draft.node_id) filter.node_id = draft.node_id
  const createdFrom = toRFC3339(draft.created_from)
  const createdTo = toRFC3339(draft.created_to)
  if (createdFrom) filter.created_from = createdFrom
  if (createdTo) filter.created_to = createdTo
  return filter
}

function positiveId(value: string): number | undefined {
  const parsed = Number(value)
  return Number.isInteger(parsed) && parsed > 0 ? parsed : undefined
}

function toRFC3339(value: string): string | undefined {
  if (!value) return undefined
  const date = new Date(value)
  return Number.isNaN(date.getTime()) ? undefined : date.toISOString()
}

function formatDate(value: string): string {
  const date = new Date(value)
  return Number.isNaN(date.getTime())
    ? value
    : new Intl.DateTimeFormat(locale.value, { dateStyle: 'medium', timeStyle: 'short' }).format(date)
}

function formatRate(value: number): string {
  return processingRates.value.ready && Number.isFinite(value) ? value.toFixed(2) + '/s' : t('admin.requestAudit.rateUnavailable')
}

function formatDuration(seconds: number): string {
  if (seconds >= 3600) return Math.floor(seconds / 3600) + 'h ' + Math.floor((seconds % 3600) / 60) + 'm'
  if (seconds >= 60) return Math.floor(seconds / 60) + 'm ' + Math.floor(seconds % 60) + 's'
  return Math.floor(seconds) + 's'
}

function prettyJson(value: unknown): string {
  try {
    return JSON.stringify(value, null, 2)
  } catch {
    return String(value)
  }
}

function exportStatusLabel(statusValue: RequestAuditExportTask['status']): string {
  return t('admin.requestAudit.status.' + statusValue)
}

function openSettings() {
  if (!configLoaded.value || loading.value) return
  settingsDraft.value = cloneRuntime(runtimeDraft.value)
  settingsModelMode.value = settingsDraft.value.model_allowlist.length === 0 ? 'all' : 'selected'
  settingsVisible.value = true
}

function closeSettings() {
  settingsVisible.value = false
}

async function loadAll() {
  loading.value = true
  loadError.value = ''
  const results = await Promise.allSettled([
    adminAPI.requestAudit.getConfig(),
    adminAPI.requestAudit.getStatus(),
    adminAPI.requestAudit.listModels(),
    loadRecords({ showError: false }),
  ] as const)
  const [configResult, statusResult, modelsResult, recordsResult] = results
  if (configResult.status === 'fulfilled') {
    config.value = configResult.value
    runtimeDraft.value = cloneRuntime(configResult.value.runtime)
    configLoaded.value = true
  }
  if (statusResult.status === 'fulfilled') status.value = statusResult.value
  if (modelsResult.status === 'fulfilled') modelGroups.value = modelsResult.value
  const requestFailure = recordsResult.status === 'fulfilled' ? recordsResult.value : recordsResult.reason
  const rejectedResult = results.slice(0, 3).find(result => result.status === 'rejected')
  const firstFailure = rejectedResult?.status === 'rejected' ? rejectedResult.reason : requestFailure
  if (firstFailure) loadError.value = firstFailure?.message || t('admin.requestAudit.loadFailed')
  loading.value = false
}

async function refreshProcessingStatus(showError = false) {
  try {
    status.value = await adminAPI.requestAudit.getStatus()
  } catch (error: any) {
    if (showError) appStore.showError(error?.message || t('admin.requestAudit.loadFailed'))
  }
}

function stopStatusPolling() {
  if (statusTimer) {
    clearInterval(statusTimer)
    statusTimer = null
  }
}

function startStatusPolling() {
  stopStatusPolling()
  if (document.visibilityState === 'hidden') return
  statusTimer = setInterval(() => { void refreshProcessingStatus() }, 5000)
}

function handleVisibilityChange() {
  if (document.visibilityState === 'hidden') {
    stopStatusPolling()
    return
  }
  void refreshProcessingStatus()
  startStatusPolling()
}

async function loadRecords(options: LoadRecordsOptions = {}): Promise<any | null> {
  const requestId = ++recordsRequestId
  const filter = { ...(options.filter ?? activeFilter.value) }
  const requestPage = options.page ?? page.value
  const requestPageSize = options.pageSize ?? pageSize.value
  loadingFiles.value = true
  const [filesResult, summaryResult] = await Promise.allSettled([
    adminAPI.requestAudit.listFiles({ ...filter, page: requestPage, page_size: requestPageSize }),
    adminAPI.requestAudit.getSummary(filter),
  ])
  if (requestId !== recordsRequestId) return null

  let failure: any = null
  if (filesResult.status === 'fulfilled' && summaryResult.status === 'fulfilled') {
    if (options.commitFilter) appliedFilter.value = filter
    page.value = requestPage
    pageSize.value = requestPageSize
    files.value = filesResult.value.items
    total.value = filesResult.value.total
    summary.value = summaryResult.value
    selectedIds.value = new Set()
  } else if (filesResult.status === 'rejected') failure = filesResult.reason
  else if (summaryResult.status === 'rejected') failure = summaryResult.reason

  loadingFiles.value = false
  if (failure && options.showError !== false) appStore.showError(failure?.message || t('admin.requestAudit.loadFailed'))
  return failure
}

function applyFilters() {
  void loadRecords({ filter: buildFilter(filterForm), page: 1, commitFilter: true })
}

function resetFilters() {
  Object.assign(filterForm, {
    protocol: '',
    requested_model: '',
    user_id: '',
    api_key_id: '',
    group_id: '',
    request_id: '',
    session_id: '',
    node_id: '',
    created_from: '',
    created_to: '',
  })
  Object.assign(advancedFilterDraft, {
    user_id: '',
    api_key_id: '',
    group_id: '',
    request_id: '',
    session_id: '',
    node_id: '',
  })
  applyFilters()
}

function openAdvancedFilters() {
  Object.assign(advancedFilterDraft, {
    user_id: filterForm.user_id,
    api_key_id: filterForm.api_key_id,
    group_id: filterForm.group_id,
    request_id: filterForm.request_id,
    session_id: filterForm.session_id,
    node_id: filterForm.node_id,
  })
  filtersVisible.value = true
}

function closeAdvancedFilters() {
  filtersVisible.value = false
}

function resetAdvancedFilters() {
  Object.assign(advancedFilterDraft, { user_id: '', api_key_id: '', group_id: '', request_id: '', session_id: '', node_id: '' })
}

function applyAdvancedFilters() {
  Object.assign(filterForm, advancedFilterDraft)
  filtersVisible.value = false
  applyFilters()
}

function changePage(value: number) {
  void loadRecords({ page: value })
}

function changePageSize(value: number) {
  void loadRecords({ page: 1, pageSize: value })
}

function toggleFile(id: number, checked: boolean) {
  const next = new Set(selectedIds.value)
  checked ? next.add(id) : next.delete(id)
  selectedIds.value = next
}

function toggleAll(checked: boolean) {
  const next = new Set(selectedIds.value)
  files.value.forEach(file => checked ? next.add(file.id) : next.delete(file.id))
  selectedIds.value = next
}

async function runSensitive<T>(action: () => Promise<T>): Promise<T | null> {
  try {
    return await stepUp.run(action)
  } catch (error: any) {
    if (isStepUpCancelled(error)) return null
    if (isStepUpBlocked(error)) {
      appStore.showError(stepUpBlockReason(error) === 'STEP_UP_ADMIN_API_KEY_FORBIDDEN' ? t('stepUp.adminApiKeyForbidden') : t('stepUp.notEnabled'))
      return null
    }
    appStore.showError(error?.message || t('admin.requestAudit.operationFailed'))
    return null
  }
}

async function saveConfig() {
  if (!configLoaded.value || settingsModelInvalid.value) return
  saving.value = true
  const payload = cloneRuntime(settingsDraft.value)
  payload.model_allowlist = settingsModelMode.value === 'all'
    ? []
    : [...new Set(payload.model_allowlist.map(model => model.trim()).filter(Boolean))]
  const updated = await runSensitive(() => adminAPI.requestAudit.updateConfig(payload))
  if (updated) {
    runtimeDraft.value = cloneRuntime(updated)
    if (config.value) config.value = { ...config.value, runtime: cloneRuntime(updated) }
    settingsVisible.value = false
    appStore.showSuccess(t('admin.requestAudit.saved'))
    const [nextStatus] = await Promise.allSettled([
      adminAPI.requestAudit.getStatus(),
      loadRecords(),
    ])
    if (nextStatus.status === 'fulfilled') status.value = nextStatus.value
  }
  saving.value = false
}

async function reindexLocal() {
  reindexing.value = true
  const result = await runSensitive(() => adminAPI.requestAudit.reindexLocal())
  if (result) {
    appStore.showSuccess(t('admin.requestAudit.reindexed', { count: result.indexed }))
    await loadRecords()
  }
  reindexing.value = false
}

function confirmSelectedDelete() {
  pendingDelete.value = 'selected'
  pendingSingleId.value = null
  confirmVisible.value = true
}

function confirmSingleDelete(id: number) {
  pendingDelete.value = 'single'
  pendingSingleId.value = id
  confirmVisible.value = true
}

function confirmFilterDelete() {
  pendingDelete.value = 'filter'
  pendingSingleId.value = null
  allConfirmInput.value = ''
  confirmVisible.value = true
}

async function executePendingDelete() {
  if (pendingDelete.value === 'filter' && !hasActiveFilter.value && allConfirmInput.value.trim() !== t('admin.requestAudit.allFilterConfirmation')) return
  const current = pendingDelete.value
  confirmVisible.value = false
  if (current === 'single' && pendingSingleId.value) {
    const result = await runSensitive(() => adminAPI.requestAudit.deleteFile(pendingSingleId.value!))
    if (result) {
      appStore.showSuccess(t('admin.requestAudit.deleted', { count: result.deleted_files }))
      await loadRecords()
    }
  }
  if (current === 'selected') {
    const ids = [...selectedIds.value]
    const result = await runSensitive(() => adminAPI.requestAudit.deleteFiles(ids))
    if (result) {
      appStore.showSuccess(t('admin.requestAudit.deleted', { count: result.deleted_files }))
      await loadRecords()
    }
  }
  if (current === 'filter') {
    const filterSnapshot = { ...activeFilter.value }
    const deleteAll = !hasActiveFilter.value
    const result = await runSensitive(() => adminAPI.requestAudit.deleteByFilter(filterSnapshot, { all: deleteAll }))
    if (result) {
      appStore.showSuccess(t('admin.requestAudit.deleted', { count: result.deleted_files }))
      await loadRecords()
    }
  }
  pendingDelete.value = null
}

async function openDetail(id: number) {
  detailVisible.value = true
  detailLoading.value = true
  detail.value = null
  const result = await runSensitive(() => adminAPI.requestAudit.getFile(id))
  detail.value = result
  detailLoading.value = false
  if (!result) detailVisible.value = false
}

function closeDetail() {
  detailVisible.value = false
  detail.value = null
}

async function createExportTask() {
  exporting.value = true
  const payload = {
    filter: { ...activeFilter.value },
    target_bytes: exportTargetBytes.value > 0 ? exportTargetBytes.value : undefined,
  }
  const result = await runSensitive(() => adminAPI.requestAudit.createExport(payload))
  if (result) {
    exportTask.value = result
    exportChunks.value = []
    appStore.showSuccess(t('admin.requestAudit.exportCreated'))
    startExportPolling(result.id)
  }
  exporting.value = false
}

function startExportPolling(id: number) {
  stopExportPolling()
  void pollExport(id)
  exportTimer = setInterval(() => { void pollExport(id) }, 2000)
}

function stopExportPolling() {
  if (exportTimer) {
    clearInterval(exportTimer)
    exportTimer = null
  }
}

async function pollExport(id: number) {
  try {
    const task = await adminAPI.requestAudit.getExport(id)
    exportTask.value = task
    if (['completed', 'failed', 'canceled', 'interrupted'].includes(task.status)) {
      stopExportPolling()
      exportChunks.value = await adminAPI.requestAudit.listExportChunks(id)
      if (task.status === 'completed') appStore.showSuccess(t('admin.requestAudit.exportCompleted'))
    } else if (task.chunk_count > 0) {
      exportChunks.value = await adminAPI.requestAudit.listExportChunks(id)
    }
  } catch {
    // Transient polling errors do not interrupt the server-side task.
  }
}

async function cancelExportTask() {
  if (!exportTask.value) return
  const result = await runSensitive(() => adminAPI.requestAudit.cancelExport(exportTask.value!.id))
  if (result) {
    exportTask.value = result
    stopExportPolling()
  }
}

async function retryExportTask() {
  if (!exportTask.value) return
  const result = await runSensitive(() => adminAPI.requestAudit.retryExport(exportTask.value!.id))
  if (result) {
    exportTask.value = result
    startExportPolling(result.id)
  }
}

async function downloadChunk(chunkNo: number) {
  if (!exportTask.value) return
  const blob = await runSensitive(() => adminAPI.requestAudit.downloadExportChunk(exportTask.value!.id, chunkNo))
  if (!blob) return
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = 'request-audit-' + exportTask.value.id + '-' + String(chunkNo).padStart(6, '0') + '.tar.gz'
  link.click()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}

onMounted(() => {
  document.addEventListener('visibilitychange', handleVisibilityChange)
  void loadAll().then(startStatusPolling)
})
onBeforeUnmount(() => {
  document.removeEventListener('visibilitychange', handleVisibilityChange)
  stopStatusPolling()
  stopExportPolling()
})
</script>
