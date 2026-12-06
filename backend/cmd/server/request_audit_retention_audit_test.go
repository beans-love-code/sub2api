package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestRequestAuditRetentionObserverRecordsManagementAudit(t *testing.T) {
	recorder := &requestAuditManagementAuditRecorder{}
	observer := newRequestAuditRetentionObserver(recorder)
	occurredAt := time.Date(2026, time.August, 15, 3, 30, 0, 0, time.UTC)

	require.NoError(t, observer(context.Background(), requestaudit.RetentionCleanupEvent{
		OccurredAt: occurredAt, NodeID: "node-1", RetentionDays: 30,
		DeletedIndexes: 12, DeletedFiles: 11, WarningCount: 1, Success: true,
	}))

	require.Len(t, recorder.entries, 1)
	require.Zero(t, recorder.asyncCalls)
	require.Equal(t, 1, recorder.syncCalls)
	entry := recorder.entries[0]
	require.Equal(t, service.AuditActionRequestAuditRetentionCleanup, entry.Action)
	require.Equal(t, "system", entry.ActorRole)
	require.Equal(t, "system", entry.AuthMethod)
	require.Equal(t, "SYSTEM", entry.Method)
	require.Equal(t, "/internal/request-audit/retention-cleanup", entry.Path)
	require.Equal(t, occurredAt, entry.CreatedAt)
	require.Equal(t, 200, entry.StatusCode)
	require.Equal(t, map[string]any{
		"node_id": "node-1", "retention_days": 30,
		"deleted_indexes": 12, "deleted_files": 11, "warning_count": 1,
	}, entry.Extra)
}

func TestRequestAuditRetentionObserverRecordsFailureWithoutSensitiveDetails(t *testing.T) {
	recorder := &requestAuditManagementAuditRecorder{}
	observer := newRequestAuditRetentionObserver(recorder)

	require.NoError(t, observer(context.Background(), requestaudit.RetentionCleanupEvent{NodeID: "node-2", RetentionDays: 7, Success: false}))

	require.Len(t, recorder.entries, 1)
	require.Equal(t, 500, recorder.entries[0].StatusCode)
	require.NotContains(t, recorder.entries[0].Extra, "error")
	require.Empty(t, recorder.entries[0].RequestBody)
}

func TestRequestAuditRetentionObserverReturnsSynchronousWriteFailure(t *testing.T) {
	writeErr := errors.New("audit insert unavailable")
	recorder := &requestAuditManagementAuditRecorder{syncErr: writeErr}
	observer := newRequestAuditRetentionObserver(recorder)

	err := observer(context.Background(), requestaudit.RetentionCleanupEvent{RetentionDays: 30, Success: true})

	require.ErrorIs(t, err, writeErr)
}

type requestAuditManagementAuditRecorder struct {
	entries    []*service.AuditLog
	asyncCalls int
	syncCalls  int
	syncErr    error
}

func (r *requestAuditManagementAuditRecorder) Record(entry *service.AuditLog) {
	r.asyncCalls++
	r.entries = append(r.entries, entry)
}

func (r *requestAuditManagementAuditRecorder) RecordSync(_ context.Context, entry *service.AuditLog) error {
	r.syncCalls++
	r.entries = append(r.entries, entry)
	return r.syncErr
}
