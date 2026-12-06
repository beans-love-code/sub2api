<template>
 <AppLayout><div class="space-y-6">
  <div><h1 class="text-2xl font-bold text-gray-900 dark:text-white">代理商管理</h1><p class="mt-2 text-sm text-gray-500">指定用户开通后才能看到代理商中心、邀请客户并获得充值佣金，新开通的代理商默认比例为 5%。关闭后停止新增返佣，保留历史记录。</p></div>
  <div class="card space-y-4 p-6">
   <form class="flex gap-3" @submit.prevent="searchUsers"><input v-model="query" class="input flex-1" placeholder="搜索用户邮箱、用户名或 ID" aria-label="搜索用户" required /><button class="btn btn-secondary" :disabled="searching">{{searching?'搜索中…':'搜索用户'}}</button></form>
   <div v-if="searched && !results.length" class="text-sm text-gray-500">未找到用户</div>
   <button v-for="u in results" :key="u.id" class="block w-full rounded-lg border border-gray-200 p-3 text-left hover:bg-gray-50 dark:border-dark-600 dark:hover:bg-dark-700" @click="selectUser(u)">{{u.email}} · {{u.username}} #{{u.id}}</button>
   <form v-if="selected" class="space-y-4 border-t border-gray-200 pt-4 dark:border-dark-600" @submit.prevent="save">
    <h2 class="font-semibold">{{selected.email}} #{{selected.id}}</h2>
    <label class="flex items-center gap-2"><input v-model="enabled" type="checkbox" data-testid="agent-enabled" />开通代理商权限</label>
    <label class="block text-sm">默认充值返利比例（%）<input v-model.number="rate" class="input mt-2 max-w-xs" type="number" min="0" max="100" step="0.001" required aria-label="佣金比例" /></label>
    <p v-if="savedEnabled" class="text-sm text-gray-500">
      当前默认比例为 {{ formatRebateRatePercent(savedRate) }}%。可在下方为每位客户设置专属比例。
    </p>
    <p class="text-sm text-gray-500">赠送余额、返利转余额不重复产生佣金。</p>
    <button class="btn btn-primary" :disabled="saving">{{saving?'保存中…':'保存代理商设置'}}</button>
   </form>
   <AdminInviterEditor v-if="selected" :key="selected.id" :user="selected" :agent-enabled="savedEnabled" :agent-rate="savedRate" />
  </div>
  <div class="card overflow-x-auto p-6"><h2 class="mb-4 text-lg font-semibold">已开通的代理商（{{agents.length}}）</h2>
   <p v-if="!agents.length" class="text-gray-500">尚未开通代理商，请先搜索并指定用户。</p>
   <table v-else class="w-full text-left text-sm"><thead><tr class="border-b"><th class="p-3">用户</th><th class="p-3">佣金比例</th><th class="p-3">操作</th></tr></thead><tbody><tr v-for="a in agents" :key="a.user_id" class="border-b border-gray-100 dark:border-dark-600"><td class="p-3">{{a.email}} #{{a.user_id}}</td><td class="p-3">{{ formatRebateRatePercent(a.rebate_rate_percent) }}%</td><td class="p-3"><button class="btn btn-secondary" @click="selectUser({id:a.user_id,email:a.email,username:a.username})">编辑</button></td></tr></tbody></table>
  </div>
 </div></AppLayout>
</template>
<script setup lang="ts">
import { onMounted,ref } from 'vue'
import AppLayout from '@/components/layout/AppLayout.vue'
import AdminInviterEditor from '@/components/admin/AdminInviterEditor.vue'
import { apiClient } from '@/api/client'
import { affiliatesAPI } from '@/api/admin/affiliates'
import { useAppStore } from '@/stores/app'
import { formatRebateRatePercent } from '@/utils/format'
type UserChoice={id:number,email:string,username:string}
type Agent={user_id:number,email:string,username:string,enabled:boolean,rebate_rate_percent:number}
const app=useAppStore(),query=ref(''),results=ref<UserChoice[]>([]),selected=ref<UserChoice|null>(null),agents=ref<Agent[]>([])
const enabled=ref(false),savedEnabled=ref(false),rate=ref(5),saving=ref(false),searching=ref(false),searched=ref(false)
const savedRate = ref(5)
function fail(e:unknown){app.showError((e as {message?:string}).message || '操作失败，请重试')}
async function load(){try{agents.value=(await apiClient.get<Agent[]>('/admin/affiliates/agents')).data}catch(e){fail(e)}}
async function searchUsers(){searching.value=true;try{results.value=await affiliatesAPI.lookupUsers(query.value);searched.value=true}catch(e){fail(e)}finally{searching.value=false}}
async function selectUser(u:UserChoice){try{const {data}=await apiClient.get<Agent>(`/admin/affiliates/users/${u.id}/agent`);selected.value=u;enabled.value=data.enabled;savedEnabled.value=data.enabled;rate.value=data.rebate_rate_percent;savedRate.value=data.rebate_rate_percent}catch(e){fail(e)}}
async function save() {
  if (!selected.value) return
  const userID = selected.value.id
  saving.value = true
  try {
    const { data } = await apiClient.put<Agent>(`/admin/affiliates/users/${userID}/agent`, {
      enabled: enabled.value,
      rebate_rate_percent: rate.value
    })
    if (selected.value?.id === userID) {
      enabled.value = data.enabled
      savedEnabled.value = data.enabled
      rate.value = data.rebate_rate_percent
      savedRate.value = data.rebate_rate_percent
    }
    app.showSuccess('代理商设置已保存')
    await load()
  } catch (error) {
    fail(error)
  } finally {
    saving.value = false
  }
}
onMounted(load)
</script>
