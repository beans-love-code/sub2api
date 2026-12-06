<template>
  <AppLayout>
    <div class="baidu-page">
      <header class="baidu-header">
        <div>
          <div class="eyebrow">{{ t('admin.baiduNetdisk.eyebrow', 'REQUEST AUDIT / STORAGE') }}</div>
          <h1>{{ t('admin.baiduNetdisk.title', '百度网盘分组上传') }}</h1>
          <p>{{ t('admin.baiduNetdisk.description', '按模型把审计记录分配到不同网盘账号。账号停用只暂停队列，不会删除授权。') }}</p>
        </div>
        <div class="header-actions">
          <div class="auto-control" :class="autoUploadEnabled ? 'is-on' : ''">
            <span class="auto-control-label">{{ t('admin.baiduNetdisk.autoUpload', '自动上传') }}</span>
            <Toggle data-test="baidu-auto-upload-toggle" :model-value="autoUploadEnabled" @update:model-value="toggleAutoUpload" />
          </div>
          <button data-test="baidu-runtime-settings" class="btn btn-secondary" :title="t('admin.baiduNetdisk.runtimeSettings', '运行资源设置')" @click="runtimeSettingsVisible = true"><Icon name="cog" size="sm" /><span class="desktop-only">{{ t('admin.baiduNetdisk.runtimeSettings', '运行资源设置') }}</span></button>
          <button data-test="baidu-run-upload-round" class="btn btn-primary inline-flex items-center gap-2" :disabled="roundSubmitting" @click="runUploadRound"><Icon name="upload" size="sm" />{{ roundSubmitting ? t('admin.baiduNetdisk.roundStarting', '建立中...') : t('admin.baiduNetdisk.runUploadRound', '立即执行上传') }}</button>
          <button class="btn btn-secondary" :disabled="loading" :title="t('common.refresh', '刷新')" @click="loadAll"><Icon name="refresh" size="sm" :class="loading ? 'animate-spin' : ''" /></button>
          <button data-test="baidu-header-authorize" class="btn btn-secondary inline-flex items-center gap-2" @click="startAuthorization()"><Icon name="key" size="sm" />{{ t('admin.baiduNetdisk.authorize', '授权账号') }}</button>
        </div>
      </header>

      <div v-if="errorMessage" class="alert-error">{{ errorMessage }}</div>

      <section class="summary-strip" aria-label="Netdisk summary">
        <div><span>{{ t('admin.baiduNetdisk.accounts', '网盘账号') }}</span><strong>{{ accounts.length }}</strong></div>
        <div><span>{{ t('admin.baiduNetdisk.enabledAccounts', '已启用') }}</span><strong>{{ enabledAccountCount }}</strong></div>
        <div><span>{{ t('admin.baiduNetdisk.activeJobs', '上传处理中') }}</span><strong data-test="active-jobs-count">{{ summaryError ? '--' : uploadSummary.active_upload_jobs }}</strong></div>
        <div><span>{{ t('admin.baiduNetdisk.cleanupPending', '待清理') }}</span><strong data-test="cleanup-pending-count">{{ summaryError ? '--' : uploadSummary.cleanup_pending }}</strong></div>
      </section>
      <section data-test="baidu-controller-status" class="controller-status" :class="`controller-${uploadStatus.state}`">
        <div class="controller-state"><span class="state-dot"></span><strong>{{ controllerStateLabel(uploadStatus.state) }}</strong></div>
        <div v-if="uploadStatus.pause_reason" data-test="baidu-controller-pause-reason" class="controller-reason">{{ uploadStatus.pause_reason }}</div>
        <div class="controller-meta">{{ t('admin.baiduNetdisk.checkInterval', '每 30 分钟检查') }}<span v-if="uploadStatus.last_checked_at"> · {{ t('admin.baiduNetdisk.lastChecked', '最近检查') }} {{ formatDate(uploadStatus.last_checked_at) }}</span></div>
      </section>
      <div v-if="summaryError" data-test="summary-load-error" class="load-error summary-load-error">{{ summaryError }}</div>

      <div class="content-grid">
        <section class="panel accounts-panel">
          <div class="panel-heading"><div><h2>{{ t('admin.baiduNetdisk.accountTitle', '网盘账号') }}</h2><p>{{ t('admin.baiduNetdisk.accountHint', '保存账号配置后再授权；账号停用只暂停自己的队列。') }}</p></div><div class="panel-heading-actions"><button data-test="baidu-add-account" class="btn btn-secondary btn-sm" @click="openAccountConfig()"><Icon name="plus" size="sm" />{{ t('admin.baiduNetdisk.addAccount', '添加账号') }}</button><span class="panel-mark">01</span></div></div>
          <div v-if="!accounts.length" class="empty-state"><Icon name="cloud" size="lg" /><p>{{ t('admin.baiduNetdisk.noAccounts', '还没有百度网盘账号') }}</p><button class="btn btn-primary btn-sm" @click="openAccountConfig()">{{ t('admin.baiduNetdisk.addAccount', '添加账号') }}</button></div>
          <div v-else class="account-list">
            <article v-for="account in accounts" :key="account.id" class="account-row">
              <div class="account-avatar"><Icon name="cloud" size="md" /></div>
              <div class="account-main"><div class="account-name">{{ account.name || account.uid }}</div><div class="account-meta">UID {{ account.uid || '-' }} <span class="dot">·</span> {{ statusLabel(account.status) }}</div><div class="account-root mono">{{ t('admin.baiduNetdisk.rootDirectory', '根目录') }}：{{ accountRemoteRoot(account) }}</div><div v-if="account.last_error" class="account-error">{{ account.last_error }}</div><template v-for="health in accountHealth(account.id)" :key="health.account_id"><div v-if="!health.available" :data-test="`baidu-account-health-error-${account.id}`" class="account-error">{{ health.reason || t('admin.baiduNetdisk.accountUnavailable', '账号暂不可用') }}</div></template></div>
              <div class="account-quota">
                <span>{{ t('admin.baiduNetdisk.usedSpace', '已使用') }}：{{ formatBytes(account.quota_used || 0) }}</span>
                <span>{{ t('admin.baiduNetdisk.remainingSpace', '剩余') }}：{{ formatBytes(remainingQuota(account)) }}</span>
                <strong>{{ t('admin.baiduNetdisk.totalSpace', '总空间') }}：{{ formatBytes(account.quota_total || 0) }}</strong>
              </div>
              <div class="account-actions"><Toggle :model-value="account.enabled" :disabled="account.status !== 'authorized'" @update:model-value="toggleAccount(account, $event)" /><button :data-test="`baidu-edit-account-config-${account.id}`" class="icon-button" :title="t('admin.baiduNetdisk.configureAccount', '配置账号')" @click="openAccountConfig(account)"><Icon name="cog" size="sm" /></button><button :data-test="`baidu-edit-account-root-${account.id}`" class="icon-button legacy-root-button" :title="t('admin.baiduNetdisk.setRootDirectory', '设置上传根目录')" @click="openRootEditor(account)"><Icon name="inbox" size="sm" /></button><button class="icon-button" :title="t('admin.baiduNetdisk.reauthorize', '重新授权')" @click="startAuthorization(account.id)"><Icon name="key" size="sm" /></button></div>
            </article>
          </div>
        </section>

        <section class="panel groups-panel">
          <div class="panel-heading"><div><h2>{{ t('admin.baiduNetdisk.groupTitle', '模型分组') }}</h2><p>{{ t('admin.baiduNetdisk.groupHint', '模型名称使用精确匹配，一个模型只能属于一个分组。') }}</p></div><button data-test="baidu-add-model-group" class="icon-button" :title="t('admin.baiduNetdisk.addGroup', '新增模型分组')" @click="openGroupEditor()"><Icon name="plus" size="sm" /></button></div>
          <div v-if="!groups.length" class="empty-state compact"><Icon name="grid" size="lg" /><p>{{ t('admin.baiduNetdisk.noGroups', '还没有模型分组') }}</p></div>
          <div v-else class="group-list">
            <article v-for="group in groups" :key="group.id" class="group-row">
              <div class="group-color" :class="group.enabled ? 'is-on' : ''"></div>
              <div class="group-main"><div class="group-title"><strong>{{ group.name }}</strong><span :class="['status-pill', group.enabled ? 'status-on' : 'status-off']">{{ group.enabled ? t('common.enabled', '启用') : t('common.disabled', '停用') }}</span></div><div class="group-route mono">{{ accountName(group.account_id) }} <span class="dot">→</span> {{ groupPathPreview(group) }}</div><div class="group-summary">{{ group.models.length }} {{ t('admin.baiduNetdisk.modelUnit', '种模型') }}</div><div class="model-chips"><span v-for="model in group.models.slice(0, 3)" :key="model">{{ model }}</span><span v-if="group.models.length > 3" class="model-more">+{{ group.models.length - 3 }}</span></div></div>
              <div class="group-actions"><button :data-test="`edit-model-group-${group.id}`" class="icon-button" :title="t('common.edit', '编辑')" @click="openGroupEditor(group)"><Icon name="edit" size="sm" /></button><button class="icon-button danger-icon" :title="t('common.delete', '删除')" @click="deleteGroup(group.id)"><Icon name="trash" size="sm" /></button></div>
            </article>
          </div>
        </section>
      </div>

      <section class="panel jobs-panel">
        <div class="panel-heading"><div><h2>{{ t('admin.baiduNetdisk.jobTitle', '上传任务') }}</h2><p>{{ t('admin.baiduNetdisk.jobHint', '每个账号独立处理，任务会在授权恢复后继续。') }}</p><p class="panel-explanation">{{ t('admin.baiduNetdisk.roundHint', '立即建立一个完整上传轮次，上传当前已满足模型分组规则的请求审计文件；手动执行不会改变自动上传开关。') }}</p></div><div class="job-actions"><button class="btn btn-secondary btn-sm" :disabled="roundSubmitting" @click="runUploadRound"><Icon name="sync" size="sm" />{{ t('admin.baiduNetdisk.runUploadRound', '立即执行上传') }}</button><button class="icon-button" :title="t('common.refresh', '刷新')" @click="refreshUploadArea"><Icon name="refresh" size="sm" /></button></div></div>
        <div class="routing-strip">
          <div v-if="unmatchedError" data-test="unmatched-load-error" class="load-error">{{ unmatchedError }}</div>
          <div v-else data-test="unmatched-routing-summary" class="routing-summary">
            <span class="routing-label">{{ t('admin.baiduNetdisk.unmatchedTitle', '待匹配') }}</span>
            <strong>{{ unmatchedModelCount }} {{ t('admin.baiduNetdisk.modelUnit', '种模型') }}</strong>
            <span>{{ unmatchedRecordCount }} {{ t('admin.baiduNetdisk.recordsUnit', '条记录') }}</span>
            <span v-for="[model, count] in unmatchedEntries.slice(0, 3)" :key="model" class="routing-model mono">{{ model }} · {{ count }}</span>
          </div>
          <button data-test="retry-unmatched-routing" class="btn btn-secondary btn-sm" :disabled="retryingUnmatched || unmatchedRecordCount === 0 || !!unmatchedError" :title="t('admin.baiduNetdisk.retryUnmatchedHint', '单次最多处理 1000 条')" @click="retryUnmatchedRouting">
            <Icon name="refresh" size="sm" :class="retryingUnmatched ? 'animate-spin' : ''" />{{ t('admin.baiduNetdisk.retryUnmatched', '重新匹配') }}
          </button>
        </div>
        <div v-if="jobsError" data-test="jobs-load-error" class="load-error jobs-load-error">{{ jobsError }}</div>
        <div class="job-table-wrap"><table class="job-table"><thead><tr><th>{{ t('admin.baiduNetdisk.jobId', '任务') }}</th><th>{{ t('admin.baiduNetdisk.target', '目标账号') }}</th><th>{{ t('admin.baiduNetdisk.remotePath', '远端路径') }}</th><th>{{ t('admin.baiduNetdisk.uploadStatus', '上传状态') }}</th><th>{{ t('admin.baiduNetdisk.cleanupStatus', '源清理') }}</th><th>{{ t('admin.baiduNetdisk.updated', '更新时间') }}</th><th aria-label="Actions"></th></tr></thead><tbody><tr v-for="job in jobs" :key="job.id"><td class="mono">#{{ job.id }}</td><td>{{ accountName(job.account_id) }}</td><td class="mono remote-cell">{{ job.remote_path }}</td><td><span :data-test="`job-upload-status-${job.id}`" :class="['status-pill', `job-${job.status}`]">{{ jobStatusLabel(job.status) }}</span><span v-if="job.last_error" class="job-error">{{ job.last_error }}</span></td><td class="cleanup-cell"><span :data-test="`job-cleanup-status-${job.id}`" :class="['status-pill', `cleanup-${job.cleanup_status || 'waiting'}`]">{{ cleanupStatusLabel(job.cleanup_status) }}</span><span v-if="job.cleanup_last_error" :data-test="`job-cleanup-error-${job.id}`" class="cleanup-error">{{ job.cleanup_last_error }}</span></td><td class="muted">{{ formatDate(job.updated_at) }}</td><td class="job-command"><button v-if="job.status === 'failed'" :data-test="`retry-job-${job.id}`" class="icon-button" :disabled="retryingJobId === job.id" :title="t('admin.baiduNetdisk.retryJob', '重试任务')" @click="retryJob(job)"><Icon name="refresh" size="sm" :class="retryingJobId === job.id ? 'animate-spin' : ''" /></button></td></tr><tr v-if="!jobs.length && !jobsError"><td colspan="7" class="table-empty">{{ t('admin.baiduNetdisk.noJobs', '暂无上传任务') }}</td></tr></tbody></table></div>
      </section>
    </div>

    <BaseDialog :show="authDialogVisible" :title="t('admin.baiduNetdisk.qrTitle', '百度网盘桌面扫码授权')" width="normal" @close="closeAuthDialog">
      <div class="auth-dialog">
        <p class="auth-copy">{{ t('admin.baiduNetdisk.qrHint', '请在桌面打开百度授权页：手机只负责扫码确认，授权码会显示在桌面页面，复制后粘贴回这里。') }}</p>
        <div class="auth-steps" aria-label="Authorization steps">
          <div class="auth-step"><span>1</span><strong>{{ t('admin.baiduNetdisk.openAuthPage', '打开桌面授权页') }}</strong></div>
          <div class="auth-step"><span>2</span><strong>{{ t('admin.baiduNetdisk.authorize', '扫码授权') }}</strong></div>
          <div class="auth-step"><span>3</span><strong>{{ t('admin.baiduNetdisk.codeLabel', '粘贴授权 code') }}</strong></div>
        </div>
        <a data-test="baidu-open-auth-page" class="btn btn-primary auth-open-link" :href="authUrl" target="_blank" rel="noopener noreferrer" @click="authPageOpened = true"><Icon name="externalLink" size="sm" />{{ t('admin.baiduNetdisk.openAuthPage', '打开百度授权页') }}</a>
        <p v-if="authPageOpened" class="auth-page-status">{{ t('admin.baiduNetdisk.authPageOpened', '授权页已在桌面新标签打开') }}</p>
        <div class="auth-expiry" :class="authExpired ? 'expired' : ''">{{ authExpired ? t('admin.baiduNetdisk.expired', '授权会话已过期，请重新生成') : `${t('admin.baiduNetdisk.expires', '有效期至')} ${formatDate(authExpiresAt)}` }}</div>
        <div class="auth-url"><span>{{ authUrl }}</span><button class="icon-button" :title="t('common.copy', '复制')" @click="copyAuthUrl"><Icon name="copy" size="sm" /></button></div>
        <label class="input-label auth-code-label" for="baidu-auth-code">{{ t('admin.baiduNetdisk.codeLabel', '授权 code / 回调 URL') }}</label>
        <textarea id="baidu-auth-code" v-model.trim="authCode" class="input auth-code" rows="3" :placeholder="t('admin.baiduNetdisk.codePlaceholder', '粘贴桌面授权页显示的 code 或完整回调地址')" />
      </div>
      <template #footer><button class="btn btn-secondary" @click="closeAuthDialog">{{ t('common.cancel', '取消') }}</button><button class="btn btn-primary" :disabled="authSubmitting || authExpired || !authCode" @click="completeAuth">{{ authSubmitting ? t('common.submitting', '提交中...') : t('admin.baiduNetdisk.complete', '完成授权') }}</button></template>
    </BaseDialog>

    <BaseDialog :show="rootDialogVisible" :title="t('admin.baiduNetdisk.rootDialogTitle', '设置上传根目录')" width="normal" @close="closeRootEditor">
      <div class="root-dialog">
        <p class="dialog-hint">{{ t('admin.baiduNetdisk.rootDirectoryHint', '此账号的新上传任务会写入该目录。目录必须位于百度应用目录 /apps/ 下，历史任务路径不会改变。') }}</p>
        <label class="input-label" for="baidu-account-root">{{ t('admin.baiduNetdisk.rootDirectory', '远程根目录') }}</label>
        <input id="baidu-account-root" v-model.trim="rootDraft" data-test="baidu-account-root" class="input w-full mono" :placeholder="t('admin.baiduNetdisk.rootPlaceholder', '/apps/sub2api')" />
        <div class="path-preview" data-test="baidu-account-root-preview"><span>{{ t('admin.baiduNetdisk.pathPreview', '路径预览') }}</span><code>{{ rootPreviewPath }}</code></div>
      </div>
      <template #footer><button class="btn btn-secondary" @click="closeRootEditor">{{ t('common.cancel', '取消') }}</button><button data-test="baidu-save-account-root" class="btn btn-primary" :disabled="rootSubmitting || rootFormInvalid" @click="saveRoot"><Icon name="check" size="sm" />{{ rootSubmitting ? t('common.saving', '保存中...') : t('common.save', '保存') }}</button></template>
    </BaseDialog>

    <BaseDialog :show="accountConfigVisible" data-test="baidu-account-config-dialog" :title="editingAccountId ? t('admin.baiduNetdisk.accountConfigTitle', '配置百度网盘账号') : t('admin.baiduNetdisk.addAccount', '添加百度网盘账号')" width="wide" @close="closeAccountConfig">
      <div class="account-config-dialog">
        <p class="dialog-hint">{{ t('admin.baiduNetdisk.accountConfigHint', '先保存账号配置，再开始授权。SecretKey 只写入服务器，不会回填。升级后账号默认停用。') }}</p>
        <div class="config-grid">
          <div><label class="input-label" for="baidu-account-name">{{ t('admin.baiduNetdisk.accountName', '账号名称') }}</label><input id="baidu-account-name" v-model.trim="accountConfigDraft.name" data-test="baidu-account-name" class="input w-full" /></div>
          <div><label class="input-label" for="baidu-account-app-key">AppKey</label><input id="baidu-account-app-key" v-model.trim="accountConfigDraft.app_key" data-test="baidu-account-app-key" class="input w-full" autocomplete="off" :placeholder="editingAccountId ? t('admin.baiduNetdisk.appKeyReenter', '为保护配置，请重新输入 AppKey') : ''" /></div>
          <div><label class="input-label" for="baidu-account-secret-key">SecretKey</label><input id="baidu-account-secret-key" v-model="accountConfigDraft.secret_key" data-test="baidu-account-secret-key" class="input w-full" type="password" autocomplete="new-password" :placeholder="editingAccountId ? t('admin.baiduNetdisk.secretKeyKeep', '留空以保留当前 SecretKey') : ''" /></div>
          <div><label class="input-label" for="baidu-account-redirect-uri">{{ t('admin.baiduNetdisk.redirectUri', '重定向 URI') }}</label><input id="baidu-account-redirect-uri" v-model.trim="accountConfigDraft.redirect_uri" data-test="baidu-account-redirect-uri" class="input w-full" /></div>
          <div><label class="input-label" for="baidu-account-type-mode">{{ t('admin.baiduNetdisk.accountTypeMode', '账号类型模式') }}</label><select id="baidu-account-type-mode" v-model="accountConfigDraft.account_type_mode" data-test="baidu-account-type-mode" class="input w-full"><option value="auto">{{ t('admin.baiduNetdisk.typeAuto', '自动识别') }}</option><option value="manual">{{ t('admin.baiduNetdisk.typeManual', '手动选择') }}</option></select></div>
          <div v-if="accountConfigDraft.account_type_mode === 'manual'"><label class="input-label" for="baidu-configured-account-type">{{ t('admin.baiduNetdisk.configuredAccountType', '账号类型') }}</label><input id="baidu-configured-account-type" v-model.trim="accountConfigDraft.configured_account_type" class="input w-full" placeholder="personal / business" /></div>
          <div><label class="input-label" for="baidu-account-part-size">{{ t('admin.baiduNetdisk.partSize', '分片大小') }}</label><select id="baidu-account-part-size" v-model.number="accountConfigDraft.part_size_bytes" data-test="baidu-account-part-size" class="input w-full"><option :value="4194304">4 MiB</option><option :value="8388608">8 MiB</option><option :value="16777216">16 MiB</option></select></div>
          <div><label class="input-label" for="baidu-account-concurrency">{{ t('admin.baiduNetdisk.uploadConcurrency', '上传并发') }}</label><input id="baidu-account-concurrency" v-model.number="accountConfigDraft.upload_concurrency" data-test="baidu-account-concurrency" class="input w-full" type="number" min="1" max="30" /></div>
          <div class="config-grid-wide"><label class="input-label" for="baidu-account-remote-root">{{ t('admin.baiduNetdisk.rootDirectory', '目标目录') }}</label><input id="baidu-account-remote-root" v-model.trim="accountConfigDraft.remote_root" data-test="baidu-account-remote-root" class="input w-full mono" placeholder="/apps/sub2api" /></div>
        </div>
      </div>
      <template #footer><button class="btn btn-secondary" @click="closeAccountConfig">{{ t('common.cancel', '取消') }}</button><button data-test="baidu-save-account-config" class="btn btn-primary" :disabled="accountConfigSubmitting || accountConfigInvalid" @click="saveAccountConfig"><Icon name="check" size="sm" />{{ accountConfigSubmitting ? t('common.saving', '保存中...') : t('common.save', '保存') }}</button><button v-if="editingAccountId" data-test="baidu-config-authorize" class="btn btn-secondary" :disabled="accountConfigSubmitting || !accountConfigSaved" @click="authorizeConfiguredAccount"><Icon name="key" size="sm" />{{ t('admin.baiduNetdisk.startAuth', '开始授权') }}</button></template>
    </BaseDialog>

    <BaseDialog :show="runtimeSettingsVisible" :title="t('admin.baiduNetdisk.runtimeSettings', '运行资源设置')" width="normal" @close="runtimeSettingsVisible = false">
      <div class="runtime-dialog">
        <p class="dialog-hint">{{ t('admin.baiduNetdisk.runtimeHint', '这些额度由系统共享，自动上传每 30 分钟检查一次。巡检周期固定为 30 分钟。') }}</p>
        <label class="input-label">{{ t('admin.baiduNetdisk.compressionConcurrency', '压缩并发') }}<input v-model.number="runtimeDraft.compression_concurrency" class="input w-full" type="number" min="1" max="16" /></label>
        <label class="input-label">{{ t('admin.baiduNetdisk.bufferBudget', '上传缓冲预算') }}<input v-model.number="runtimeDraft.upload_buffer_budget_bytes" class="input w-full" type="number" min="1048576" /></label>
        <label class="input-label">{{ t('admin.baiduNetdisk.archiveMax', '本地归档上限') }}<input v-model.number="runtimeDraft.local_archive_max_bytes" class="input w-full" type="number" min="1048576" /></label>
        <div class="read-only-setting"><span>{{ t('admin.baiduNetdisk.checkInterval', '巡检周期') }}</span><strong>30 {{ t('admin.baiduNetdisk.minutes', '分钟') }}</strong></div>
      </div>
      <template #footer><button class="btn btn-secondary" @click="runtimeSettingsVisible = false">{{ t('common.cancel', '取消') }}</button><button data-test="baidu-save-runtime-settings" class="btn btn-primary" :disabled="runtimeSettingsSubmitting" @click="saveRuntimeSettings">{{ runtimeSettingsSubmitting ? t('common.saving', '保存中...') : t('common.save', '保存') }}</button></template>
    </BaseDialog>

    <BaseDialog :show="groupDialogVisible" :title="editingGroupId ? t('admin.baiduNetdisk.groupEdit', '编辑模型分组') : t('admin.baiduNetdisk.groupEditor', '新增模型分组')" width="normal" @close="groupDialogVisible = false">
      <div class="space-y-4">
        <div><label class="input-label">{{ t('admin.baiduNetdisk.groupName', '分组名称') }}</label><input v-model.trim="groupDraft.name" data-test="baidu-group-name" class="input w-full" /></div>
        <div><label class="input-label">{{ t('admin.baiduNetdisk.targetAccount', '目标网盘账号') }}</label><select v-model.number="groupDraft.account_id" class="input w-full"><option :value="0">{{ t('admin.baiduNetdisk.selectAccount', '选择已授权账号') }}</option><option v-for="account in authorizedAccounts" :key="account.id" :value="account.id">{{ account.name }} · {{ account.uid }}</option></select></div>
        <div class="path-preview group-path-preview" data-test="baidu-group-path-preview"><div class="path-preview-heading"><span>{{ t('admin.baiduNetdisk.automaticPath', '自动上传路径') }}</span><span class="path-rule">{{ t('admin.baiduNetdisk.automaticPathHint', '账号根目录 + 日期 + 模型名') }}</span></div><code>{{ groupPathPreview(groupDraft, groupModels) }}</code></div>
        <RequestAuditModelPicker
          v-model="groupModels"
          mode="selected"
          :groups="modelCatalogGroups"
          :show-mode="false"
          :invalid="groupModels.length === 0"
          :title="t('admin.baiduNetdisk.models', '精确模型名称')"
          :hint="t('admin.baiduNetdisk.modelsHint', '从完整模型目录中选择；一个模型只能分配到一个网盘分组。')"
        />
      </div>
      <template #footer><button class="btn btn-secondary" @click="groupDialogVisible = false">{{ t('common.cancel', '取消') }}</button><button data-test="baidu-save-model-group" class="btn btn-primary" :disabled="groupSubmitting || groupFormInvalid" @click="saveGroup">{{ groupSubmitting ? t('common.saving', '保存中...') : t('common.save', '保存') }}</button></template>
    </BaseDialog>
    <TotpStepUpDialog :controller="stepUp" />
  </AppLayout>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { adminAPI, type BaiduNetdiskAccount, type BaiduNetdiskAccountConfigInput, type BaiduNetdiskCleanupStatus, type BaiduNetdiskModelGroup, type BaiduNetdiskRuntimeSettings, type BaiduNetdiskUploadAccountHealth, type BaiduNetdiskUploadControllerState, type BaiduNetdiskUploadControllerStatus, type BaiduNetdiskUploadJob, type BaiduNetdiskUploadRound, type BaiduNetdiskUploadSummary, type BaiduUploadJobStatus, type RequestAuditModelGroup } from '@/api/admin'
import AppLayout from '@/components/layout/AppLayout.vue'
import BaseDialog from '@/components/common/BaseDialog.vue'
import Toggle from '@/components/common/Toggle.vue'
import TotpStepUpDialog from '@/components/auth/TotpStepUpDialog.vue'
import Icon from '@/components/icons/Icon.vue'
import RequestAuditModelPicker from '@/components/admin/request-audit/RequestAuditModelPicker.vue'
import { useStepUp, isStepUpBlocked, isStepUpCancelled, stepUpBlockReason } from '@/composables/useStepUp'
import { useAppStore } from '@/stores'

const { t } = useI18n(); const appStore = useAppStore(); const stepUp = useStepUp()
const accounts = ref<BaiduNetdiskAccount[]>([]); const groups = ref<BaiduNetdiskModelGroup[]>([]); const jobs = ref<BaiduNetdiskUploadJob[]>([]); const loading = ref(false); const errorMessage = ref('')
const uploadSummary = ref<BaiduNetdiskUploadSummary>({ active_upload_jobs: 0, cleanup_pending: 0, cleanup_completed: 0 })
const jobsError = ref(''); const summaryError = ref(''); const unmatchedError = ref(''); const unmatchedModels = ref<Record<string, number>>({})
const modelCatalogGroups = ref<RequestAuditModelGroup[]>([])
const retryingJobId = ref(0); const retryingUnmatched = ref(false)
const authDialogVisible = ref(false); const authSubmitting = ref(false); const authUrl = ref(''); const authState = ref(''); const authCode = ref(''); const authExpiresAt = ref(''); const authPageOpened = ref(false); const authExpired = computed(() => !!authExpiresAt.value && Date.now() >= Date.parse(authExpiresAt.value))
const groupDialogVisible = ref(false); const groupSubmitting = ref(false); const groupModels = ref<string[]>([]); const editingGroupId = ref(0); const groupDraft = ref({ name: '', account_id: 0, remote_dir: '', enabled: true })
const rootDialogVisible = ref(false); const rootSubmitting = ref(false); const rootAccount = ref<BaiduNetdiskAccount | null>(null); const rootDraft = ref('')
const autoUploadEnabled = ref(false)
const uploadStatus = ref<BaiduNetdiskUploadControllerStatus>({ state: 'administrator_disabled', accounts: [] })
const activeRound = ref<BaiduNetdiskUploadRound | null>(null)
const roundSubmitting = ref(false)
const runtimeSettingsVisible = ref(false)
const runtimeSettingsSubmitting = ref(false)
const runtimeDraft = ref<BaiduNetdiskRuntimeSettings>({ auto_upload_enabled: false, compression_concurrency: 2, upload_buffer_budget_bytes: 134217728, local_archive_max_bytes: 4294967296, check_interval_seconds: 1800 })
const accountConfigVisible = ref(false)
const accountConfigSubmitting = ref(false)
const editingAccountId = ref(0)
const accountConfigSaved = ref(false)
const accountConfigDraft = ref<BaiduNetdiskAccountConfigInput>({ name: '', app_key: '', secret_key: '', redirect_uri: 'oob', account_type_mode: 'auto', configured_account_type: '', remote_root: '/apps/sub2api', upload_concurrency: 4, part_size_bytes: 4 * 1024 * 1024 })
let pollTimer: ReturnType<typeof setInterval> | undefined
const enabledAccountCount = computed(() => accounts.value.filter((item) => item.enabled).length); const authorizedAccounts = computed(() => accounts.value.filter((item) => item.status === 'authorized'))
const unmatchedEntries = computed(() => Object.entries(unmatchedModels.value).filter(([, count]) => count > 0).sort((left, right) => right[1] - left[1] || left[0].localeCompare(right[0])))
const unmatchedModelCount = computed(() => unmatchedEntries.value.length)
const unmatchedRecordCount = computed(() => unmatchedEntries.value.reduce((total, [, count]) => total + count, 0))
const groupFormInvalid = computed(() => !groupDraft.value.name || !groupDraft.value.account_id || groupModels.value.length === 0)
const rootFormInvalid = computed(() => !rootDraft.value.trim())
const accountConfigInvalid = computed(() => !accountConfigDraft.value.name?.trim() || !accountConfigDraft.value.app_key?.trim() || (!editingAccountId.value && !accountConfigDraft.value.secret_key?.trim()) || !accountConfigDraft.value.redirect_uri?.trim() || (accountConfigDraft.value.account_type_mode === 'manual' && !accountConfigDraft.value.configured_account_type?.trim()))
const accountName = (id: number) => accounts.value.find((item) => item.id === id)?.name || `#${id}`
const accountRemoteRoot = (account?: BaiduNetdiskAccount | null) => normalizeRemoteRoot(account?.remote_root)
const normalizeRemoteRoot = (root?: string) => {
  const value = (root || '/apps/sub2api').trim().replace(/\\+/g, '/').replace(/\/{2,}/g, '/').replace(/\/$/, '')
  return value.startsWith('/apps/') || value === '/apps' ? value : '/apps/sub2api'
}
const modelPathSegment = (model?: string) => (model || '<model>').trim() || '<model>'
const groupPathPreview = (group: { account_id: number; models?: string[] }, models?: string[]) => {
  const selected = models || group.models || []
  const model = selected.length === 1 ? modelPathSegment(selected[0]) : '<model>'
  return `${accountRemoteRoot(accounts.value.find((item) => item.id === group.account_id))}/YYYY-MM-DD/${model}/${model}-YYYY-MM-DD-part-00001.zip`
}
const rootPreviewPath = computed(() => `${normalizeRemoteRoot(rootDraft.value)}/YYYY-MM-DD/<model>/<model>-YYYY-MM-DD-part-00001.zip`)
const remainingQuota = (account: BaiduNetdiskAccount) => account.quota_remaining ?? Math.max((account.quota_total || 0) - (account.quota_used || 0), 0)
const statusLabel = (status: string) => ({ authorized: t('admin.baiduNetdisk.authorized', '已授权'), unauthorized: t('admin.baiduNetdisk.unauthorized', '未授权'), reauth_required: t('admin.baiduNetdisk.reauth', '需重新授权'), error: t('common.error', '错误') }[status] || status)
const jobStatusLabel = (status: BaiduUploadJobStatus) => ({ pending: t('admin.baiduNetdisk.jobPending', '等待中'), packaging: t('admin.baiduNetdisk.jobPackaging', '打包中'), ready: t('admin.baiduNetdisk.jobReady', '待上传'), uploading: t('admin.baiduNetdisk.jobUploading', '上传中'), completed: t('admin.baiduNetdisk.jobCompleted', '已上传'), paused: t('admin.baiduNetdisk.jobPaused', '已暂停'), failed: t('admin.baiduNetdisk.jobFailed', '失败') }[status] || status)
const cleanupStatusLabel = (status?: BaiduNetdiskCleanupStatus) => ({ waiting: t('admin.baiduNetdisk.cleanupWaiting', '等待上传完成'), pending: t('admin.baiduNetdisk.cleanupPendingStatus', '待清理'), completed: t('admin.baiduNetdisk.cleanupCompleted', '已清理') }[status || 'waiting'])
const formatBytes = (value: number) => { if (!value) return '0 B'; const units = ['B', 'KB', 'MB', 'GB', 'TB']; const index = Math.min(Math.floor(Math.log(value) / Math.log(1024)), units.length - 1); return `${(value / 1024 ** index).toFixed(index ? 1 : 0)} ${units[index]}` }
const formatDate = (value?: string) => value ? new Date(value).toLocaleString() : '-'
const controllerStateLabel = (state: BaiduNetdiskUploadControllerState) => ({ administrator_disabled: t('admin.baiduNetdisk.controllerDisabled', '管理员已关闭自动上传'), running: t('admin.baiduNetdisk.controllerRunning', '正常运行'), no_enabled_accounts: t('admin.baiduNetdisk.controllerNoEnabledAccounts', '没有启用账号'), all_accounts_unavailable: t('admin.baiduNetdisk.controllerAllUnavailable', '所有账号不可用'), baidu_unavailable: t('admin.baiduNetdisk.controllerBaiduUnavailable', '百度网盘不可用'), error: t('admin.baiduNetdisk.controllerError', '检查异常') }[state] || state)
const accountHealth = (id: number): BaiduNetdiskUploadAccountHealth[] => (uploadStatus.value.accounts || []).filter((item) => item.account_id === id)
async function runSensitive<T>(action: () => Promise<T>): Promise<T | null> { try { return await stepUp.run(action) } catch (error: any) { if (!isStepUpCancelled(error) && !isStepUpBlocked(error)) appStore.showError(error?.message || t('common.operationFailed', '操作失败')); else if (isStepUpBlocked(error) && stepUpBlockReason(error) === 'STEP_UP_ADMIN_API_KEY_FORBIDDEN') appStore.showError(t('stepUp.adminApiKeyForbidden', '请使用管理员会话完成敏感操作')); return null } }
async function loadAll() { loading.value = true; errorMessage.value = ''; const uploadState = Promise.all([loadJobs(), loadUnmatchedRouting(), loadAutomationState(), loadRuntimeSettings()]); try { const [accountResult, groupResult, modelResult] = await Promise.all([adminAPI.baiduNetdisk.listAccounts(), adminAPI.baiduNetdisk.listModelGroups(), adminAPI.requestAudit.listModels()]); accounts.value = accountResult; groups.value = groupResult; modelCatalogGroups.value = modelResult } catch (error: any) { errorMessage.value = error?.message || t('common.loadFailed', '加载失败') } finally { await uploadState; loading.value = false } }
async function loadJobs() { jobsError.value = ''; summaryError.value = ''; const [jobResult, summaryResult] = await Promise.allSettled([adminAPI.baiduNetdisk.listJobs(), adminAPI.baiduNetdisk.getSummary()]); if (jobResult.status === 'fulfilled') jobs.value = jobResult.value; else jobsError.value = t('admin.baiduNetdisk.jobsLoadFailed', '上传任务加载失败，请重试'); if (summaryResult.status === 'fulfilled') uploadSummary.value = summaryResult.value; else summaryError.value = t('admin.baiduNetdisk.summaryLoadFailed', '任务汇总加载失败，请重试') }
async function loadUnmatchedRouting() { unmatchedError.value = ''; try { const result = await adminAPI.baiduNetdisk.listUnmatchedRouting(); unmatchedModels.value = result.unmatched_models || {} } catch { unmatchedError.value = t('admin.baiduNetdisk.unmatchedLoadFailed', '待匹配模型加载失败，请重试') } }
async function loadRuntimeSettings() { try { const result = await adminAPI.baiduNetdisk.getRuntimeSettings(); runtimeDraft.value = { ...runtimeDraft.value, ...result }; autoUploadEnabled.value = result.auto_upload_enabled } catch { /* runtime settings are optional while an older server is upgrading */ } }
async function loadAutomationState() { const [statusResult, activeResult] = await Promise.allSettled([adminAPI.baiduNetdisk.getUploadStatus(), adminAPI.baiduNetdisk.getActiveUploadRound()]); if (statusResult.status === 'fulfilled') uploadStatus.value = statusResult.value; if (activeResult.status === 'fulfilled') activeRound.value = activeResult.value.active ? activeResult.value.round || null : null }
async function refreshUploadArea() { await Promise.all([loadJobs(), loadUnmatchedRouting()]) }
async function toggleAccount(account: BaiduNetdiskAccount, enabled: boolean) { if (!enabled && !window.confirm(t('admin.baiduNetdisk.disableConfirm', '停用这个网盘后，它的待上传队列将暂停。确定继续吗？'))) return; const result = await runSensitive(() => adminAPI.baiduNetdisk.setAccountEnabled(account.id, enabled)); if (result) { account.enabled = enabled; appStore.showSuccess(enabled ? t('admin.baiduNetdisk.enabledToast', '账号已启用') : t('admin.baiduNetdisk.disabledToast', '账号已停用')) } }
async function toggleAutoUpload(value: boolean) { const nextValue = value === autoUploadEnabled.value ? !autoUploadEnabled.value : value; const previous = autoUploadEnabled.value; autoUploadEnabled.value = nextValue; const result = await runSensitive(() => adminAPI.baiduNetdisk.updateRuntimeSettings({ auto_upload_enabled: nextValue })); if (result) { autoUploadEnabled.value = result.auto_upload_enabled; runtimeDraft.value = { ...runtimeDraft.value, ...result }; appStore.showSuccess(result.auto_upload_enabled ? t('admin.baiduNetdisk.autoEnabledToast', '自动上传已开启') : t('admin.baiduNetdisk.autoDisabledToast', '自动上传已关闭')) } else autoUploadEnabled.value = previous }
async function startAuthorization(accountId = 0) { const result = await runSensitive(() => adminAPI.baiduNetdisk.beginAuthorization(accountId)); if (!result) return; authUrl.value = result.url; authState.value = result.state; authExpiresAt.value = result.expires_at; authCode.value = ''; authPageOpened.value = false; authDialogVisible.value = true; openAuthorizationPage() }
async function completeAuth() { authSubmitting.value = true; const result = await runSensitive(() => adminAPI.baiduNetdisk.completeAuthorization(authState.value, authCode.value)); if (result) { appStore.showSuccess(t('admin.baiduNetdisk.authorizedToast', '百度网盘授权成功')); closeAuthDialog(); await loadAll() } authSubmitting.value = false }
function closeAuthDialog() { authDialogVisible.value = false; authUrl.value = ''; authState.value = ''; authCode.value = ''; authPageOpened.value = false }
function openAuthorizationPage() { try { authPageOpened.value = !!window.open(authUrl.value, '_blank', 'noopener,noreferrer') } catch { authPageOpened.value = false } }
async function copyAuthUrl() { try { await navigator.clipboard.writeText(authUrl.value); appStore.showSuccess(t('common.copied', '已复制')) } catch { /* clipboard permission is optional */ } }
function openRootEditor(account: BaiduNetdiskAccount) { rootAccount.value = account; rootDraft.value = accountRemoteRoot(account); rootDialogVisible.value = true }
function closeRootEditor() { rootDialogVisible.value = false; rootAccount.value = null; rootDraft.value = '' }
async function saveRoot() {
  if (rootFormInvalid.value || !rootAccount.value) return
  rootSubmitting.value = true
  const account = rootAccount.value
  const result = await runSensitive(() => adminAPI.baiduNetdisk.setAccountRemoteRoot(account.id, rootDraft.value.trim()))
  if (result) {
    const index = accounts.value.findIndex((item) => item.id === account.id)
    if (index >= 0) accounts.value[index] = { ...accounts.value[index], ...result, remote_root: result.remote_root || rootDraft.value.trim() }
    closeRootEditor()
    appStore.showSuccess(t('admin.baiduNetdisk.rootSaved', '上传根目录已保存'))
  }
  rootSubmitting.value = false
}
function resetAccountConfigDraft(account?: BaiduNetdiskAccount) { accountConfigDraft.value = { name: account?.name || '', app_key: '', secret_key: '', redirect_uri: account?.redirect_uri || 'oob', account_type_mode: account?.account_type_mode || 'auto', configured_account_type: account?.configured_account_type || '', remote_root: accountRemoteRoot(account), upload_concurrency: account?.upload_concurrency || 4, part_size_bytes: account?.part_size_bytes || 4 * 1024 * 1024, version: account?.version || 0 } }
async function openAccountConfig(account?: BaiduNetdiskAccount) { editingAccountId.value = account?.id || 0; accountConfigSaved.value = !!account; resetAccountConfigDraft(account); accountConfigVisible.value = true; if (account) { try { const result = await adminAPI.baiduNetdisk.getAccountConfig(account.id); resetAccountConfigDraft(result); editingAccountId.value = result.id; accountConfigSaved.value = true } catch { /* keep the list summary available for editing */ } } }
function closeAccountConfig() { accountConfigVisible.value = false; editingAccountId.value = 0; accountConfigSaved.value = false; resetAccountConfigDraft() }
async function saveAccountConfig() {
  if (accountConfigInvalid.value) return
  accountConfigSubmitting.value = true
  const input = { ...accountConfigDraft.value, name: accountConfigDraft.value.name.trim(), app_key: accountConfigDraft.value.app_key.trim(), secret_key: accountConfigDraft.value.secret_key?.trim() || '', redirect_uri: accountConfigDraft.value.redirect_uri.trim(), remote_root: accountConfigDraft.value.remote_root?.trim() || '/apps/sub2api' }
  const result = await runSensitive(() => editingAccountId.value ? adminAPI.baiduNetdisk.updateAccountConfig(editingAccountId.value, input) : adminAPI.baiduNetdisk.createAccountConfig(input))
  if (result) {
    const index = accounts.value.findIndex((item) => item.id === result.id)
    if (index >= 0) accounts.value[index] = { ...accounts.value[index], ...result }
    else accounts.value.push(result)
    editingAccountId.value = result.id
    accountConfigSaved.value = true
    accountConfigDraft.value = { ...input, secret_key: '', version: result.version || input.version || 0 }
    appStore.showSuccess(t('admin.baiduNetdisk.accountConfigSaved', '账号配置已保存，现在可以开始授权'))
  }
  accountConfigSubmitting.value = false
}
async function authorizeConfiguredAccount() { if (!editingAccountId.value || !accountConfigSaved.value) return; const accountID = editingAccountId.value; closeAccountConfig(); await startAuthorization(accountID) }
function openGroupEditor(group?: BaiduNetdiskModelGroup) { editingGroupId.value = group?.id || 0; groupDraft.value = group ? { name: group.name, account_id: group.account_id, remote_dir: group.remote_dir || '', enabled: group.enabled } : { name: '', account_id: authorizedAccounts.value[0]?.id || 0, remote_dir: '', enabled: true }; groupModels.value = [...(group?.models || [])]; groupDialogVisible.value = true }
async function saveGroup() { if (groupFormInvalid.value) return; groupSubmitting.value = true; const input = { name: groupDraft.value.name, account_id: groupDraft.value.account_id, enabled: groupDraft.value.enabled, models: [...groupModels.value] }; const result = await runSensitive(() => editingGroupId.value ? adminAPI.baiduNetdisk.updateModelGroup(editingGroupId.value, input) : adminAPI.baiduNetdisk.createModelGroup(input)); if (result) { const index = groups.value.findIndex((item) => item.id === result.id); if (index >= 0) groups.value[index] = result; else groups.value.push(result); groupDialogVisible.value = false; const savedMessage = t('admin.baiduNetdisk.groupSaved', '模型分组已保存'); appStore.showSuccess(result.routing_warning ? `${savedMessage}；${result.routing_warning}` : savedMessage); await loadUnmatchedRouting() } groupSubmitting.value = false }
async function deleteGroup(id: number) { if (!window.confirm(t('admin.baiduNetdisk.confirmDelete', '确定删除这个模型分组吗？'))) return; const result = await runSensitive(() => adminAPI.baiduNetdisk.deleteModelGroup(id)); if (result) groups.value = groups.value.filter((item) => item.id !== id) }
async function runUploadRound() { const activeStatus = activeRound.value?.status; if (activeRound.value && activeStatus && ['pending', 'scanning', 'running', 'paused'].includes(activeStatus)) { appStore.showSuccess(t('admin.baiduNetdisk.roundAlreadyActive', '已有上传轮次正在处理')); return } roundSubmitting.value = true; const result = await runSensitive(() => adminAPI.baiduNetdisk.createUploadRound()); if (result) { activeRound.value = result.round; appStore.showSuccess(result.created ? t('admin.baiduNetdisk.roundCreated', '已建立完整上传轮次') : t('admin.baiduNetdisk.roundAlreadyActive', '已有上传轮次正在处理')); await Promise.all([refreshUploadArea(), loadAutomationState()]) } roundSubmitting.value = false }
async function saveRuntimeSettings() { runtimeSettingsSubmitting.value = true; const result = await runSensitive(() => adminAPI.baiduNetdisk.updateRuntimeSettings({ compression_concurrency: runtimeDraft.value.compression_concurrency, upload_buffer_budget_bytes: runtimeDraft.value.upload_buffer_budget_bytes, local_archive_max_bytes: runtimeDraft.value.local_archive_max_bytes })); if (result) { runtimeDraft.value = { ...runtimeDraft.value, ...result }; appStore.showSuccess(t('admin.baiduNetdisk.runtimeSaved', '运行资源设置已保存')); runtimeSettingsVisible.value = false } runtimeSettingsSubmitting.value = false }
async function retryUnmatchedRouting() { if (!unmatchedEntries.value.length) return; retryingUnmatched.value = true; const result = await runSensitive(() => adminAPI.baiduNetdisk.retryUnmatchedRouting([], 1000)); if (result) { await loadUnmatchedRouting(); appStore.showSuccess(`${t('admin.baiduNetdisk.retryUnmatchedDone', '重新匹配已处理')} ${result.routed + result.paused} ${t('admin.baiduNetdisk.recordsUnit', '条记录')}，${t('admin.baiduNetdisk.remaining', '剩余')} ${unmatchedRecordCount.value} ${t('admin.baiduNetdisk.recordsUnit', '条记录')}`) } retryingUnmatched.value = false }
async function retryJob(job: BaiduNetdiskUploadJob) { retryingJobId.value = job.id; const result = await runSensitive(() => adminAPI.baiduNetdisk.retryJob(job.id)); if (result) { appStore.showSuccess(result.disposition === 'requeued_for_replanning' ? t('admin.baiduNetdisk.retryReplanning', '已移除旧任务，文件将重新规划上传') : t('admin.baiduNetdisk.retryQueued', '任务已重新进入上传队列')); await loadJobs() } retryingJobId.value = 0 }
onMounted(async () => { await loadAll(); pollTimer = setInterval(async () => { await loadAutomationState(); if (activeRound.value) await refreshUploadArea() }, 30000) })
onUnmounted(() => { if (pollTimer) { clearInterval(pollTimer); pollTimer = undefined } })
</script>

<style scoped>
.baidu-page { --ink: #17212b; --muted: #6d7884; --line: #dbe2e8; --accent: #1677ff; color: var(--ink); padding-bottom: 3rem; }
.baidu-header { display: flex; justify-content: space-between; gap: 2rem; align-items: flex-start; margin-bottom: 1.5rem; }
.eyebrow { color: var(--accent); font: 700 0.68rem/1.2 ui-monospace, SFMono-Regular, Menlo, monospace; letter-spacing: .08em; }
.baidu-header h1 { margin: .45rem 0 .4rem; font-size: 1.75rem; font-weight: 700; letter-spacing: 0; }
.baidu-header p, .panel-heading p { color: var(--muted); font-size: .875rem; margin: 0; }
.header-actions, .job-actions { display: flex; gap: .55rem; align-items: center; }
.header-actions { justify-content: flex-end; flex-wrap: wrap; }
.auto-control { min-height: 2.25rem; display: flex; align-items: center; gap: .65rem; padding: .35rem .7rem; border: 1px solid var(--line); background: #fff; }
.auto-control.is-on { border-color: #9bc7a9; background: #f2fbf5; }
.auto-control-label { color: #52606c; font-size: .78rem; font-weight: 650; white-space: nowrap; }
.summary-strip { display: grid; grid-template-columns: repeat(4, 1fr); border: 1px solid var(--line); background: #fff; margin-bottom: 1.25rem; }
.summary-strip div { padding: 1rem 1.1rem; border-right: 1px solid var(--line); } .summary-strip div:last-child { border-right: 0; }
.summary-strip span { display: block; color: var(--muted); font-size: .72rem; text-transform: uppercase; letter-spacing: .05em; } .summary-strip strong { display: block; margin-top: .28rem; font-size: 1.45rem; }
.summary-load-error { margin-top: -1.25rem; margin-bottom: 1.25rem; border-top: 0; }
.controller-status { display: grid; grid-template-columns: auto minmax(0, 1fr) auto; align-items: center; gap: .75rem 1.1rem; min-height: 3.15rem; padding: .7rem 1rem; margin: -1px 0 1.25rem; border: 1px solid var(--line); background: #f8fafb; }
.controller-state { display: flex; align-items: center; gap: .5rem; font-size: .8rem; white-space: nowrap; }
.state-dot { width: .5rem; height: .5rem; border-radius: 50%; background: #8995a0; }
.controller-running .state-dot { background: #2d9b61; }
.controller-all_accounts_unavailable .state-dot, .controller-baidu_unavailable .state-dot, .controller-error .state-dot { background: #c84f4f; }
.controller-reason { min-width: 0; overflow-wrap: anywhere; color: #a33e3e; font-size: .75rem; }
.controller-meta { color: var(--muted); font-size: .72rem; text-align: right; white-space: nowrap; }
.content-grid { display: grid; grid-template-columns: 1.15fr .85fr; gap: 1.25rem; margin-bottom: 1.25rem; }
.panel { background: #fff; border: 1px solid var(--line); box-shadow: 0 8px 24px rgba(23,33,43,.04); }
.panel-heading { display: flex; justify-content: space-between; gap: 1rem; padding: 1.1rem 1.25rem; border-bottom: 1px solid var(--line); } .panel-heading h2 { margin: 0 0 .28rem; font-size: 1rem; } .panel-mark { color: #a8b2bc; font: 700 .75rem ui-monospace, monospace; }
.panel-heading-actions { display: flex; align-items: center; gap: .65rem; flex: 0 0 auto; }
.panel-heading-actions .btn, .job-actions .btn { display: inline-flex; align-items: center; gap: .35rem; }
.panel-explanation { max-width: 52rem; margin-top: .45rem !important; color: #52606c !important; line-height: 1.5; }
.account-row, .group-row { display: flex; align-items: center; gap: .8rem; padding: .9rem 1.25rem; border-bottom: 1px solid #edf1f4; } .account-row:last-child, .group-row:last-child { border-bottom: 0; }
.account-avatar { display: grid; place-items: center; width: 2.4rem; height: 2.4rem; color: var(--accent); background: #eaf3ff; border-radius: .4rem; flex: 0 0 auto; }
.account-main, .group-main { min-width: 0; flex: 1; } .account-name, .group-title { font-weight: 650; font-size: .9rem; } .account-meta, .group-route { color: var(--muted); font-size: .75rem; margin-top: .2rem; } .account-root { color: #5d6d7b; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; margin-top: .25rem; } .dot { margin: 0 .25rem; color: #b5bec7; }
.account-quota { display: flex; flex-direction: column; text-align: right; gap: .18rem; font-size: .72rem; color: var(--muted); } .account-quota strong { color: var(--ink); font-size: .75rem; }
.account-actions, .group-actions { display: flex; align-items: center; gap: .35rem; } .icon-button { display: inline-grid; place-items: center; width: 2rem; height: 2rem; border: 0; background: transparent; color: #7b8792; cursor: pointer; } .icon-button:hover { color: var(--accent); background: #f0f5fa; } .danger-icon:hover { color: #d64242; }
.account-error, .job-error, .cleanup-error { color: #c44949; font-size: .72rem; margin-top: .3rem; display: block; } .empty-state { display: grid; place-items: center; gap: .65rem; min-height: 13rem; color: var(--muted); text-align: center; padding: 1rem; } .empty-state.compact { min-height: 10rem; }
.group-color { width: .28rem; align-self: stretch; background: #cbd4dc; border-radius: 1rem; } .group-color.is-on { background: var(--accent); } .group-title { display: flex; align-items: center; gap: .5rem; } .group-summary { color: var(--muted); font-size: .72rem; margin-top: .3rem; } .model-chips { display: flex; flex-wrap: wrap; gap: .3rem; margin-top: .45rem; } .model-chips span { max-width: 15rem; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; padding: .15rem .38rem; background: #f3f6f8; color: #43515e; font: .68rem ui-monospace, monospace; } .model-chips .model-more { color: var(--accent); background: #eaf3ff; }
.status-pill { display: inline-flex; padding: .16rem .42rem; border-radius: .25rem; font-size: .68rem; font-weight: 650; white-space: nowrap; } .status-on, .job-completed, .cleanup-completed { color: #16734a; background: #e4f6ed; } .status-off, .job-paused, .cleanup-waiting { color: #66717c; background: #edf0f2; } .job-pending, .job-ready, .job-packaging, .cleanup-pending { color: #8c5c12; background: #fff2d7; } .job-uploading { color: #1265b0; background: #e4f1ff; } .job-failed { color: #b33d3d; background: #fde9e9; }
.job-table-wrap { overflow-x: auto; } .job-table { width: 100%; border-collapse: collapse; font-size: .8rem; } .job-table th { padding: .7rem 1.1rem; text-align: left; color: var(--muted); font-size: .68rem; font-weight: 700; text-transform: uppercase; letter-spacing: .04em; background: #f8fafb; } .job-table td { padding: .78rem 1.1rem; border-top: 1px solid #edf1f4; vertical-align: middle; } .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: .72rem; } .muted { color: var(--muted); } .remote-cell { max-width: 20rem; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; } .table-empty { padding: 2.5rem !important; color: var(--muted); text-align: center; }
.routing-strip { min-height: 3rem; display: flex; align-items: center; justify-content: space-between; gap: .75rem; padding: .55rem 1.1rem; border-bottom: 1px solid var(--line); background: #fbfcfd; } .routing-summary { min-width: 0; display: flex; align-items: center; flex-wrap: wrap; gap: .45rem .65rem; color: var(--muted); font-size: .75rem; } .routing-label { color: var(--ink); font-weight: 700; } .routing-summary strong { color: #9a6415; font-size: .78rem; } .routing-model { padding: .12rem .35rem; background: #f0f3f5; color: #53606c; } .load-error { color: #a33e3e; font-size: .75rem; } .jobs-load-error { padding: .7rem 1.1rem; border-bottom: 1px solid #f0c9c9; background: #fff8f8; }
.cleanup-cell { min-width: 8.5rem; max-width: 16rem; } .job-command { width: 3rem; text-align: right; }
.alert-error { padding: .75rem 1rem; border: 1px solid #f0c9c9; color: #a33e3e; background: #fff5f5; margin-bottom: 1rem; font-size: .82rem; } .dialog-hint { color: var(--muted); font-size: .8rem; line-height: 1.55; margin: 0; } .root-dialog { display: grid; gap: .75rem; } .path-preview { display: grid; gap: .35rem; padding: .65rem .75rem; border: 1px solid #d8e6f4; background: #f7fbff; color: #4e6172; font-size: .72rem; } .path-preview code { display: block; overflow-wrap: anywhere; color: #1c4f81; font: .72rem/1.5 ui-monospace, SFMono-Regular, Menlo, monospace; } .path-preview-heading { display: flex; justify-content: space-between; gap: .75rem; color: var(--ink); font-weight: 650; } .path-rule { color: var(--muted); font-weight: 400; } .group-path-preview { margin-top: .15rem; } .account-config-dialog { display: grid; gap: 1rem; } .config-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: .85rem 1rem; } .config-grid > div { min-width: 0; } .config-grid-wide { grid-column: 1 / -1; } .runtime-dialog { display: grid; gap: .85rem; } .runtime-dialog .input { display: block; margin-top: .35rem; } .read-only-setting { display: flex; align-items: center; justify-content: space-between; gap: 1rem; padding: .7rem .8rem; border: 1px solid var(--line); background: #f7f9fa; color: var(--muted); font-size: .78rem; } .read-only-setting strong { color: var(--ink); } .auth-dialog { display: grid; gap: .85rem; } .auth-copy { color: var(--muted); font-size: .82rem; line-height: 1.55; margin: 0; } .auth-steps { display: grid; grid-template-columns: repeat(3, 1fr); gap: .45rem; width: 100%; } .auth-step { display: flex; align-items: center; gap: .45rem; min-width: 0; padding: .55rem .6rem; border: 1px solid var(--line); background: #fbfcfd; color: #43515e; font-size: .72rem; } .auth-step span { display: grid; place-items: center; width: 1.35rem; height: 1.35rem; flex: 0 0 auto; border-radius: 50%; background: #eaf3ff; color: var(--accent); font: 700 .7rem ui-monospace, monospace; } .auth-step strong { overflow-wrap: anywhere; } .auth-open-link { justify-self: center; text-decoration: none; } .auth-page-status { margin: -.3rem 0 0; color: #16734a; font-size: .75rem; text-align: center; } .auth-expiry { color: #64717d; font-size: .75rem; text-align: center; } .auth-expiry.expired { color: #c44949; } .auth-url { display: flex; align-items: center; gap: .3rem; width: 100%; padding: .45rem .55rem; background: #f4f7f9; color: #607080; font: .67rem ui-monospace, monospace; } .auth-url span { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; flex: 1; } .auth-code-label { align-self: start; } .auth-code { width: 100%; font-family: ui-monospace, monospace; font-size: .78rem; }
@media (max-width: 1024px) { .content-grid { grid-template-columns: 1fr; } }
@media (max-width: 640px) { .baidu-header { flex-direction: column; gap: 1rem; } .header-actions { width: 100%; justify-content: flex-start; } .header-actions .btn-primary { flex: 1 1 11rem; } .desktop-only { display: none; } .auto-control { flex: 1 1 auto; justify-content: space-between; } .summary-strip { grid-template-columns: repeat(2, 1fr); } .summary-strip div:nth-child(2) { border-right: 0; } .summary-strip div:nth-child(-n+2) { border-bottom: 1px solid var(--line); } .controller-status { grid-template-columns: 1fr; gap: .35rem; } .controller-meta { text-align: left; white-space: normal; } .panel-heading { align-items: flex-start; flex-wrap: wrap; } .panel-heading-actions { width: 100%; justify-content: space-between; } .job-actions { width: 100%; justify-content: space-between; } .account-row { align-items: flex-start; flex-wrap: wrap; } .account-quota { margin-left: 3.2rem; text-align: left; } .account-actions { margin-left: auto; } .config-grid { grid-template-columns: 1fr; } .config-grid-wide { grid-column: auto; } .auth-steps { grid-template-columns: 1fr; } }
</style>
