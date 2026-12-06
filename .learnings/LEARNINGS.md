# Learnings

## [LRN-20260819-014] correction

**Logged**: 2026-08-19T10:12:13+08:00
**Priority**: high
**Status**: pending
**Area**: config

### Summary
百度网盘账号的 OAuth 凭证和上传运行参数必须通过后台账号配置流持久化，不能依赖服务端 YAML 静态值。

### Details
用户以 newapi 的单账号配置弹窗为目标：管理员应在同一流程中填写 AppKey、SecretKey、重定向 URI、目标根目录和账号运行参数，再完成授权。当前 sub2api 将这些关键参数写在服务端静态配置中，不符合多账号独立管理和升级后可维护性要求。

### Suggested Action
设计数据库驱动的账号配置与授权流程，并明确账号级参数和进程级资源上限的边界；静态配置仅用于兼容迁移或安全默认值，不再作为账号上传功能的日常配置入口。

### Metadata
- Source: user_feedback
- Related Files: backend/internal/config/config.go, backend/ent/schema/baidu_netdisk_account.go, frontend/src/views/admin/BaiduNetdiskUploadView.vue
- Tags: baidu-netdisk, account-configuration, oauth, runtime-config

---

## [LRN-20260815-001] correction

**Logged**: 2026-08-15T00:00:00+08:00
**Priority**: high
**Status**: pending
**Area**: backend

### Summary
多百度网盘上传不能只做按模型组的静态分流，必须同时保证 session 不被拆到多个网盘。

### Details
用户的核心目标是突破单个百度网盘账号的上传速度限制，同时要求一个 session 完整落在一个网盘。模型组负责新 session 的初始选盘，session 首次选盘后必须持久化粘性绑定，后续即使更换模型也跟随原网盘，不能按模型重新拆分。

### Suggested Action
设计“模型初始路由 + session 粘性绑定 + 单盘上传账本”的方案，并将 session 不跨盘、断点续传和配置变更不漂移作为验收标准。

### Metadata
- Source: user_feedback
- Related Files: backend/internal/requestaudit/export.go
- Tags: baidu-netdisk, session-continuity, audit-export

---

## [LRN-20260818-013] correction

**Logged**: 2026-08-18T03:06:00+08:00
**Priority**: high
**Status**: resolved
**Area**: infra

### Summary
请求审计同时受服务端静态开关和后台运行配置控制，运行配置启用不等于网关已经开始采集。

### Details
`request_audit.enabled` 会参与 `SnapshotStore` 的有效采集判断；只有静态配置和数据库中的 `capture_enabled` 都为 true，网关中间件才会创建记录。后台页面可以正常保存模型范围和采集策略，但静态开关关闭时会显示“服务端静态开关未启用”，并保持 `started=false`。

### Suggested Action
部署后同时验证静态配置、`/api/v1/admin/request-audit/config`、`/api/v1/admin/request-audit/status`，并观察 `request_audit_files` 数量或审计目录是否增长；不能只看后台保存是否成功。

### Metadata
- Source: user_feedback
- Related Files: deploy/config.example.yaml, backend/internal/requestaudit/config_store.go, backend/internal/requestaudit/manager.go
- Tags: deployment, request-audit, static-config, runtime-config

### Resolution
- **Resolved**: 2026-08-18T03:06:00+08:00
- **Notes**: 已启用服务器静态开关并验证线上记录持续增加。

---

## [LRN-20260818-012] correction

**Logged**: 2026-08-18T02:36:00+08:00
**Priority**: high
**Status**: resolved
**Area**: infra

### Summary
部署百度网盘功能时必须同步迁移服务端 OAuth 配置，不能只更新镜像和数据库。

### Details
百度授权页面能够生成二维码不代表 OAuth 配置完整；当 `baidu_netdisk.client_id` 缺失时，后端仍会返回授权地址，但其中 `client_id` 为空。当前实现要求将百度控制台 AppKey 配置为 `client_id`、SecretKey 配置为 `client_secret`，并固定使用 `redirect_uri: oob`；AppID 和 SignKey 不参与这条 OAuth 流程。

### Suggested Action
后续部署或迁移应把 `data/config.yaml` 中的 `baidu_netdisk` 配置纳入清单，并在切换后通过真实授权启动接口验证 `client_id` 非空、`redirect_uri=oob`，再确认百度授权页返回成功。

### Metadata
- Source: user_feedback
- Related Files: deploy/config.example.yaml, backend/internal/service/baidu_netdisk_client.go
- Tags: deployment, baidu-netdisk, oauth, configuration

### Resolution
- **Resolved**: 2026-08-18T02:36:00+08:00
- **Notes**: 已在服务器补齐配置、重启应用，并通过真实接口和百度授权页验证。

---

## [LRN-20260816-001] correction

**Logged**: 2026-08-16T15:00:00+08:00
**Priority**: high
**Status**: pending
**Area**: config

### Summary
本地管理员密码必须严格按用户指定值设置为 `admin@sub2api.local`。

### Details
此前本地管理员邮箱和用户名已经正确，但密码仍沿用了上一轮的临时值 `admin`。用户明确要求账号密码都使用 `admin@sub2api.local`，登录账号仍使用邮箱格式。

### Suggested Action
修改本地数据库管理员记录的 bcrypt 密码哈希，并用真实登录接口验证邮箱、密码、管理员角色和二次验证状态。

### Metadata
- Source: user_feedback
- Related Files: deploy/.env, users table
- Tags: local-admin, password, login

---

## [LRN-20260816-002] correction

**Logged**: 2026-08-16T18:20:00+08:00
**Priority**: high
**Status**: pending
**Area**: backend

### Summary
请求审计不能仅以主流程可用判断“功能完整”，还必须覆盖吞吐、崩溃恢复、背压、批量索引和可观测性。

### Details
此前对 sub2api 的结论偏重采集字段、上传路由和清理闭环，低估了 new-api 在文件锁、discard 恢复、批量落库、持续背压与运行监控方面的工程完整度。用户指出两者差异仍然明显，说明评估标准应从“能采集并上传”提升到“在高负载和故障下仍可证明不丢、不重、不阻塞主请求”。

### Suggested Action
后续审计类功能评估必须按采集、持久化、恢复、索引、背压、监控、上传、清理八个维度逐项给出证据和风险等级，避免把已有功能点等同于生产级完整性。

### Metadata
- Source: user_feedback
- Related Files: backend/internal/requestaudit, backend/internal/service/request_audit_service.go
- Tags: request-audit, completeness, durability, observability

---
## [LRN-20260816-010] best_practice

**Logged**: 2026-08-16T19:40:00+08:00
**Priority**: high
**Status**: pending
**Area**: backend

### Summary
在将 JSON 字符串用作稳定标识前，必须在 `json.Unmarshal` 之前验证原始 `json.RawMessage` 的 UTF-8。

### Details
Go JSON 解码器会把字符串中的非法 UTF-8 字节替换为 `U+FFFD`。如果先解码、后验证，多个不同坏字节序列可能被归并成同一 Session 或关联标识，破坏审计关联的唯一性。

### Suggested Action
用于 Session、cache key、response ID 等稳定标识的 helper 应先检查 raw JSON 字节，再解码字符串并执行 rune/control/length 校验；覆盖顶层、嵌套 metadata 和复合 Claude Code user_id。

### Metadata
- Source: code_review
- Related Files: backend/internal/requestaudit/finalizer.go
- Tags: json, utf8, identifiers, audit
- Pattern-Key: harden.json_identifier_utf8_before_decode

---

## [LRN-20260817-011] knowledge_gap

**Logged**: 2026-08-17T12:35:40+08:00
**Priority**: medium
**Status**: resolved
**Area**: backend

### Summary
本项目的 `*_notx.sql` 迁移只允许并发索引语句，不能用于 `VALIDATE CONSTRAINT`。

### Details
为降低大表添加 CHECK 约束的锁风险，不能在同一个事务中先 `ADD ... NOT VALID` 再验证，因为 `ADD` 获取的 `ACCESS EXCLUSIVE` 会持有到事务提交。也不能把验证放进 `*_notx.sql`，迁移 runner 会拒绝非并发索引语句。正确做法是基础迁移只添加 `NOT VALID` 约束并提交，再由后续独立的普通事务迁移执行 `VALIDATE CONSTRAINT`。

### Suggested Action
涉及大表约束时使用相邻的两个普通迁移文件，例如 `231_*.sql` 添加 `NOT VALID`，`231b_*.sql` 单独验证；同时测试文件排序、重放和最终 `convalidated` 状态。

### Metadata
- Source: error
- Related Files: backend/internal/repository/migrations_runner.go, backend/migrations/231_request_audit_upload_batch_runtime.sql
- Tags: postgres, migrations, locking, constraints

### Resolution
- **Resolved**: 2026-08-17T12:35:40+08:00
- **Notes**: 已纠正 Task 2 实现代理，要求使用独立普通迁移执行约束验证。

---
