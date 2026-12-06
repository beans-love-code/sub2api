import { computed, ref, watch } from 'vue'
import { useAuthStore } from '@/stores/auth'
import { apiClient } from '@/api/client'
const enabled = ref(false)
let owner: number | undefined
export function useAgentAccess() {
 const auth = useAuthStore()
 async function refreshAgentAccess(): Promise<boolean> {
  const id=auth.user?.id
  if (!id || !auth.isAuthenticated) {enabled.value=false;owner=undefined;return false}
  if (owner!==id) enabled.value=false
  owner=id
  try {const {data}=await apiClient.get<{enabled:boolean}>('/user/agent-status');if(auth.user?.id===id) enabled.value=data.enabled===true}
  catch {if(auth.user?.id===id) enabled.value=false}
  return enabled.value && owner===auth.user?.id
 }
 watch(()=>auth.user,()=>{void refreshAgentAccess()},{immediate:true})
 return {canUseAgent:computed(()=>enabled.value && owner===auth.user?.id),refreshAgentAccess}
}
