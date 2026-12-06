# Request Audit Overflow Storage Design

## Goal

Allow any number of Sub2API load nodes to continue capturing request audits when their configured local filesystem reaches a per-node usage threshold. New requests selected for overflow write their spool directly to a designated Sub2API storage receiver over an authenticated internal HTTP API, where the receiver persists the spool on its own disk and runs the existing finalizer.

## Context

The request audit recorder creates a local spool before forwarding a generation request. Its frames are appended while the request runs, then the manager finalizes the spool into a JSON file and writes an index row to the shared PostgreSQL database. Audit detail, exports, deletion, retention, and reindexing currently assume files live under one local root. The repository has an S3-compatible client, but an S3 multipart object is not readable until completion and does not preserve the spool's synchronous checkpoint behavior. A Sub2API receiver can reuse the current spool format and durable `Sync`/`Commit` semantics.

## Configuration and node model

Each load process has a stable `request_audit.node_id`, a local disk usage threshold, a configured overflow receiver node ID, receiver URL, and shared bearer token. These are instance-level deployment settings, because each load node can have a different disk and each process must make its own local-versus-remote decision. The number of load nodes is not encoded in application logic: adding a node means assigning a unique node ID and the same receiver configuration.

The receiver is a normal Sub2API process with an explicitly enabled internal audit receiver and a private audit root. It may also handle load, but it does not have to. The receiver URL can be changed from its public address to its private address when the servers gain an internal network; stored data remains addressed by stable receiver node ID.

## Request data flow

1. At recorder creation, the load node checks usage on the filesystem containing its configured audit root.
2. Below the threshold, the existing local spool writer is used.
3. At or above the threshold, the recorder opens a spool on the configured receiver. Frames are batched over authenticated HTTP and appended to a receiver-owned local spool. A checkpoint request waits for the receiver to `Sync` its file. Commit seals the receiver spool and queues it on the receiver's existing finalizer.
4. The receiver finalizes the record and writes its index into shared PostgreSQL. The index records both the originating load node and the node that physically stores the file.
5. Detail, export, and deletion use the stored node ID to access the receiver's authenticated internal file API. Local legacy records continue to use their existing local paths.

The internal API is limited to spool creation, append, checkpoint, commit, discard, file read, and file delete. All routes require the receiver token, enforce request and frame size limits, and validate relative file paths. Only receiver mode exposes the API. The transport URL must use HTTPS on the public network; switching to a private address later requires only a configuration update.

## Disk threshold and failure behavior

The initial implementation measures the filesystem that contains the configured `request_audit.root_dir`. It does not select among multiple mounted filesystems; automatic multi-volume selection is a separate follow-up requested by the user. The threshold is checked when each recorder starts, so an in-flight request remains on the selected destination.

When overflow is selected, the node never silently falls back to its local disk. If the receiver cannot accept or persist data, `fail_closed` rejects the request before upstream dispatch when possible. `fail_open` allows the upstream request to proceed without an audit record and reports the storage error through manager health. No audit index is written until a complete record is durably finalized.

## Shared index and management behavior

Add a storage node ID to request-audit file indexes, with legacy rows defaulting to their source node ID. Keep the existing `file_path` relative-path validation and identify the physical host separately. The receiver owns finalization and indexing for remote spools. Read and delete operations route by storage node ID; exports use the same record reader so records on the receiver can be exported from any load node configured with that receiver.

Local reindexing remains local. Remote receiver files are indexed by the receiver's normal finalizer, so remote reindexing is performed on the receiver. Retention and filtered deletion can remove both local records and receiver-hosted records through the storage-aware delete boundary.

## Security and operations

The internal API uses a dedicated bearer token configured outside shared PostgreSQL. Tokens must be long random values and must not be returned by admin APIs or logs. Public-network operation requires TLS. The receiver remains disabled unless explicitly configured. Status output should expose the local filesystem usage, selected threshold, and receiver reachability without exposing credentials.

The third storage server has not yet been provided, so deployment and public-network performance cannot be verified during this code change. The code and configuration will be testable with an in-process receiver; rollout documentation will identify the server-side settings required later.

## Alternatives considered

- **S3-compatible object storage:** a good shared final-record store, and the repository already has an S3 client. It does not directly support the spool's append and checkpoint contract without building segmented objects, recovery scanning, and multipart lifecycle handling. That adds more moving parts than a Sub2API receiver for this request-forwarding use case.
- **NFS/SSHFS mounted storage:** simple path-level access but adds filesystem mount, locking, and cross-node atomic rename assumptions to a security-sensitive spool. It also does not provide an authenticated application-level receiver.
- **Post-request copy:** easy to implement but still consumes the load node's disk for the entire request, so it does not solve the reported full-disk condition.

