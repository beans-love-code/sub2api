# Request Audit Overflow Storage Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Route audit requests to a receiver node when the source node's configured audit filesystem reaches its threshold, while keeping logs readable and manageable across all configured load nodes.

**Architecture:** Add a per-instance node and threshold configuration, a disk-aware spool factory, and an authenticated internal receiver API that writes frames using the existing durable spool implementation. Persist the physical storage node in the shared index and route reads, exports, deletes, and retention through a storage-aware file access boundary.

**Tech Stack:** Go, Gin, PostgreSQL migrations, existing requestaudit spool/finalizer, Go `net/http`, Vue/TypeScript only if the existing request-audit status screen needs new operational fields.

---

### Task 1: Define node and overflow configuration

**Files:**
- Modify: `backend/internal/config/config.go`
- Test: `backend/internal/config/request_audit_test.go`
- Modify: sample configuration documentation under `docs/`

**Steps:**
1. Write failing config tests for stable node ID, threshold bounds, receiver mode, receiver URL, and required token combinations.
2. Run `go test ./internal/config -run RequestAudit` from `backend/` and confirm the new cases fail for missing fields/validation.
3. Add static fields for node ID, threshold percentage, overflow receiver node ID/URL/token, receiver enablement, and receiver root. Never serialize the token in API responses.
4. Run the focused tests and `go test ./internal/config`.

### Task 2: Select a spool based on disk usage

**Files:**
- Modify: `backend/internal/requestaudit/middleware.go`
- Modify: `backend/internal/requestaudit/recorder.go`
- Create: `backend/internal/requestaudit/storage_router.go`
- Create: `backend/internal/requestaudit/storage_router_test.go`

**Steps:**
1. Write tests for below-threshold local routing, at/above-threshold remote routing, statfs errors, and stable destination selection for an in-flight recorder.
2. Run the new tests and verify the expected missing behavior.
3. Add an injectable filesystem usage probe and spool factory so selection happens before the first request frame is written.
4. Ensure selected-remote failures follow `fail_open`/`fail_closed` without local fallback.
5. Run `go test ./internal/requestaudit -run 'StorageRouter|Middleware'`.

### Task 3: Implement the authenticated receiver spool protocol

**Files:**
- Create: `backend/internal/requestaudit/remote_spool.go`
- Create: `backend/internal/requestaudit/remote_spool_test.go`
- Create: `backend/internal/handler/internal/request_audit_receiver.go`
- Create: `backend/internal/handler/internal/request_audit_receiver_test.go`
- Modify: `backend/internal/server/routes/` receiver route mounting and tests

**Steps:**
1. Write receiver tests for authentication, bounded frame batches, ordered append, checkpoint durability, commit, discard, and path validation.
2. Run focused receiver tests and verify they fail before implementation.
3. Implement receiver-owned spool sessions that delegate append/checkpoint/commit/discard to the current local `spoolWriter` and enqueue committed files on the receiver's manager.
4. Implement the source `recorderSpool` client with bounded frame batching, request timeouts, token authentication, and no local fallback.
5. Add protocol limits and make the internal route unavailable unless receiver mode is enabled.
6. Run `go test ./internal/requestaudit ./internal/handler/internal ./internal/server/routes`.

### Task 4: Persist physical storage ownership

**Files:**
- Create: `backend/migrations/<next>_request_audit_storage_node.sql`
- Modify: `backend/internal/requestaudit/repository.go`
- Modify: `backend/internal/repository/request_audit_file_repo.go`
- Modify: `backend/internal/requestaudit/finalizer.go`
- Test: request-audit migration and repository tests

**Steps:**
1. Add migration tests proving legacy rows map storage ownership to their source node and new rows retain an explicit storage node ID.
2. Run migration/repository tests and verify the new assertions fail.
3. Add the nullable/backfilled storage node column and include it in insert, upsert, read, batch, and scan paths.
4. Set the source node on local files and the receiver node on remotely finalized files.
5. Run focused migration and repository tests.

### Task 5: Route record reads and deletes by storage node

**Files:**
- Modify: `backend/internal/requestaudit/manager.go`
- Modify: `backend/internal/handler/admin/request_audit_handler.go`
- Modify: `backend/internal/requestaudit/export.go`
- Test: manager, handler, and export tests

**Steps:**
1. Add tests showing an index stored on the receiver can be read, exported, and deleted from a source node through the authenticated receiver client.
2. Run focused tests and verify they fail because access is currently local-only.
3. Introduce a storage-aware read/delete interface keyed by `FileIndex.StorageNodeID`; preserve safe local-path checks for local records.
4. Route retention and filtered deletion through the same storage-aware boundary and keep index deletion conditional on successful file deletion.
5. Run `go test ./internal/requestaudit ./internal/handler/admin ./internal/service` for affected packages.

### Task 6: Expose node-level operational status and rollout configuration

**Files:**
- Modify: request-audit status DTO/handler/API types and existing admin screen if needed
- Modify: `docs/`
- Test: request-audit handler/frontend tests

**Steps:**
1. Add tests for status fields reporting node ID, measured local usage, threshold, selected receiver, and receiver health without returning the token.
2. Run the focused tests and confirm they fail.
3. Implement safe status reporting and a short deployment guide for configuring load and receiver nodes.
4. Run relevant Go and frontend checks.

### Task 7: Verify integration and compatibility

**Steps:**
1. Run `go test ./internal/requestaudit ./internal/config ./internal/repository ./internal/handler/admin ./internal/server/routes` from `backend/`.
2. Run `go test ./...` from `backend/` if the affected package suite passes.
3. Run the frontend request-audit test suite and typecheck if API/status UI types changed.
4. Review `git diff --check`, confirm `.learnings/ERRORS.md` remains untouched, and inspect migration compatibility with existing local audit files.
5. Do not attempt production deployment until the storage receiver host and credentials are supplied.

