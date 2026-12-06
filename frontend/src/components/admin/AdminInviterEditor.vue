<template>
  <section class="space-y-4 border-t border-gray-200 pt-5 dark:border-dark-600" aria-label="邀请关系设置">
    <h2 class="text-lg font-semibold">邀请关系设置</h2>
    <p class="text-sm text-gray-500">为代理商 {{ user.email }} #{{ user.id }} 添加客户。每个客户只能绑定一位代理商，新增客户会保留已绑定的客户。</p>
    <p v-if="!agentEnabled" class="text-sm text-amber-600">请先开通并保存代理商权限，再添加客户。</p>
    <template v-else>
      <form class="flex gap-3" @submit.prevent="search">
        <input v-model="query" class="input flex-1" aria-label="搜索客户" placeholder="客户的邮箱、用户名或 ID" :disabled="saving" required />
        <button type="submit" class="btn btn-secondary" :disabled="searching || saving">搜索客户</button>
      </form>
      <p v-if="searched && !results.length" class="text-sm text-gray-500">未找到可选客户</p>
      <label v-for="candidate in results" :key="candidate.id" class="flex items-center gap-3 rounded-lg border border-gray-200 p-3 dark:border-dark-600">
        <input type="checkbox" :aria-label="`选择客户 ${candidate.id}`" :checked="isSelected(candidate.id) || isExisting(candidate.id)" :disabled="saving || isExisting(candidate.id)" @change="toggle(candidate)" />
        {{ describe(candidate) }}<span v-if="isExisting(candidate.id)" class="text-sm text-gray-500">已绑定</span>
      </label>
      <div v-if="pending.length" class="space-y-2">
        <p class="text-sm">待添加 {{ pending.length }} 位客户（每次最多 100 位）：</p>
        <div class="flex flex-wrap gap-2">
          <button v-for="candidate in pending" :key="candidate.id" type="button" class="btn btn-secondary" :disabled="saving" :aria-label="`取消选择客户 ${candidate.id}`" @click="toggle(candidate)">{{ describe(candidate) }} ×</button>
        </div>
      </div>
      <button type="button" class="btn btn-primary" :disabled="saving || !pending.length || pending.length > 100" @click="add">{{ saving ? '添加中…' : '添加所选客户' }}</button>
    </template>
    <div class="space-y-3">
      <h3 class="font-semibold">已绑定客户（{{ total }}）</h3>
      <p v-if="loading" class="text-sm text-gray-500">正在读取客户列表…</p>
      <button v-else-if="!loaded" type="button" class="btn btn-secondary" @click="load">重新读取客户列表</button>
      <template v-else>
        <p v-if="!customers.length" class="text-sm text-gray-500">暂无已绑定客户</p>
        <div v-for="customer in customers" :key="customer.id" class="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-gray-200 p-3 dark:border-dark-600">
          <div class="min-w-0 space-y-1">
            <div class="break-all">{{ describe(customer) }}</div>
            <div class="text-sm text-gray-500 dark:text-dark-400">
              <template v-if="customer.effective_rebate_rate_percent != null">
                当前返利 {{ formatRebateRatePercent(customer.effective_rebate_rate_percent) }}%
                <span v-if="agentEnabled">（{{ customer.rebate_rate_percent == null ? '代理商默认' : '客户专属' }}）</span>
              </template>
              <template v-else>当前无生效返利比例</template>
            </div>
          </div>
          <div class="flex flex-wrap gap-2">
            <button
              v-if="agentEnabled"
              type="button"
              class="btn btn-secondary"
              :disabled="saving"
              :aria-label="`编辑客户 ${customer.id} 的返利比例`"
              @click="editRebateRate(customer)"
            >编辑返利比例</button>
            <button type="button" class="btn btn-secondary" :disabled="saving" :aria-label="`移除客户 ${customer.id}`" @click="removing = customer">移除客户</button>
          </div>
          <form
            v-if="agentEnabled && rebateEditor?.customerId === customer.id"
            class="w-full space-y-2"
            aria-label="设置客户返利比例"
            @submit.prevent="saveRebateRate"
          >
            <label class="block text-sm">
              客户专属返利比例（%）
              <input
                v-model="rebateEditor.value"
                class="input mt-1 max-w-xs"
                inputmode="decimal"
                placeholder="留空沿用代理商默认"
                :disabled="saving"
              />
            </label>
            <p class="text-sm text-gray-500 dark:text-dark-400">范围为 0–100%，最多三位小数。留空沿用代理商默认比例，填 0 则不返利。保存后用于后续充值。</p>
            <div class="flex gap-2">
              <button type="submit" class="btn btn-primary" :disabled="saving">保存比例</button>
              <button type="button" class="btn btn-secondary" :disabled="saving" @click="rebateEditor = null">取消</button>
            </div>
          </form>
        </div>
        <div v-if="total > pageSize" class="flex items-center gap-3">
          <button type="button" class="btn btn-secondary" :disabled="saving || page <= 1" @click="changePage(-1)">上一页</button>
          <span>第 {{ page }} / {{ Math.ceil(total / pageSize) }} 页</span>
          <button type="button" class="btn btn-secondary" :disabled="saving || page * pageSize >= total" @click="changePage(1)">下一页</button>
        </div>
      </template>
    </div>
    <div v-if="removing" class="space-y-3 rounded-lg bg-amber-50 p-4 dark:bg-amber-900/20" role="alert">
      <p>确认移除客户 {{ describe(removing) }}？移除后停止向此代理商新增返佣，历史佣金和其他客户保留。</p>
      <div class="flex gap-3">
        <button type="button" class="btn btn-primary" :disabled="saving" @click="remove">确认移除</button>
        <button type="button" class="btn btn-secondary" :disabled="saving" @click="removing = null">取消</button>
      </div>
    </div>
  </section>
</template>

<script setup lang="ts">
import { onMounted, ref, watch } from 'vue'
import { apiClient } from '@/api/client'
import { affiliatesAPI, type AgentCustomer, type SimpleUser } from '@/api/admin/affiliates'
import { useAppStore } from '@/stores/app'
import { formatRebateRatePercent } from '@/utils/format'

const props = defineProps<{ user: SimpleUser; agentEnabled: boolean; agentRate?: number }>()
const app = useAppStore()
const customers = ref<AgentCustomer[]>([]), pending = ref<SimpleUser[]>([]), results = ref<SimpleUser[]>([])
const query = ref(''), page = ref(1), total = ref(0), pageSize = 20
const loading = ref(false), loaded = ref(false), searching = ref(false), searched = ref(false), saving = ref(false)
const removing = ref<SimpleUser | null>(null)
const rebateEditor = ref<{ customerId: number; value: string } | null>(null)
let searchSequence = 0
let loadSequence = 0
function describe(user: SimpleUser) { return `${user.email} #${user.id}` }
function fail(error: unknown) { app.showError((error as { message?: string }).message || '操作失败，请重试') }
function isSelected(id: number) { return pending.value.some(u => u.id === id) }
function isExisting(id: number) { return customers.value.some(u => u.id === id) }
function toggle(user: SimpleUser) {
  if (saving.value || isExisting(user.id)) return
  if (isSelected(user.id)) pending.value = pending.value.filter(u => u.id !== user.id)
  else if (pending.value.length < 100) pending.value.push(user)
  else app.showError('每次最多添加 100 位客户')
}
async function load() {
  const sequence = ++loadSequence
  loading.value = true
  loaded.value = false
  try {
    const data = await affiliatesAPI.listAgentCustomers(props.user.id, page.value, pageSize)
    if (sequence !== loadSequence) return
    customers.value = data.items
    total.value = data.total
    loaded.value = true
  } catch (error) {
    if (sequence === loadSequence) fail(error)
  } finally {
    if (sequence === loadSequence) loading.value = false
  }
}
async function changePage(delta: number) {
  rebateEditor.value = null
  page.value += delta
  await load()
}
function editRebateRate(customer: AgentCustomer) {
  rebateEditor.value = {
    customerId: customer.id,
    value: customer.rebate_rate_percent == null ? '' : formatRebateRatePercent(customer.rebate_rate_percent),
  }
}
async function saveRebateRate() {
  const editor = rebateEditor.value
  if (saving.value || !props.agentEnabled || !editor) return
  const value = editor.value.trim()
  const rate = value === '' ? null : Number(value)
  if (rate !== null && (!/^(?:\d+(?:\.\d{0,3})?|\.\d{1,3})$/.test(value) || rate > 100)) {
    app.showError('请输入 0–100 之间的返利比例，最多三位小数')
    return
  }
  saving.value = true
  try {
    await affiliatesAPI.updateAgentCustomerRebateRate(props.user.id, editor.customerId, rate)
    rebateEditor.value = null
    app.showSuccess('客户返利比例已保存')
    await load()
  } catch (error) {
    fail(error)
  } finally {
    saving.value = false
  }
}
async function search() {
  const sequence = ++searchSequence
  searching.value = true
  try {
    const users = await affiliatesAPI.lookupUsers(query.value)
    if (sequence !== searchSequence) return
    results.value = users.filter(u => u.id !== props.user.id)
    searched.value = true
  } catch (error) { if (sequence === searchSequence) fail(error) }
  finally { if (sequence === searchSequence) searching.value = false }
}
async function add() {
  if (saving.value || !props.agentEnabled || !pending.value.length || pending.value.length > 100) return
  saving.value = true
  try {
    const result = await affiliatesAPI.addAgentCustomers(props.user.id, pending.value.map(u => u.id))
    app.showSuccess(`已添加 ${result.added} 位客户${result.already_bound ? `，${result.already_bound} 位已绑定` : ''}`)
    pending.value = []
    rebateEditor.value = null
    page.value = 1
    await load()
  } catch (error) { fail(error) }
  finally { saving.value = false }
}
async function remove() {
  if (saving.value || !removing.value) return
  saving.value = true
  try {
    await apiClient.put(`/admin/affiliates/users/${removing.value.id}/inviter`, { inviter_id: null, expected_inviter_id: props.user.id })
    app.showSuccess('客户已移除，历史佣金保留')
    if (rebateEditor.value?.customerId === removing.value.id) rebateEditor.value = null
    removing.value = null
    if (customers.value.length === 1 && page.value > 1) page.value--
    await load()
  } catch (error) { fail(error); await load() }
  finally { saving.value = false }
}
watch(() => [props.agentEnabled, props.agentRate], () => {
  if (!props.agentEnabled) rebateEditor.value = null
  void load()
})
onMounted(load)
</script>
