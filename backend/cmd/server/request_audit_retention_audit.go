package main

import (
	"context"
	"net/http"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

type managementAuditRecorder interface {
	RecordSync(context.Context, *service.AuditLog) error
}

func bindRequestAuditRetentionObserver(manager *requestaudit.Manager, recorder managementAuditRecorder) {
	if manager == nil {
		return
	}
	manager.SetRetentionCleanupObserver(newRequestAuditRetentionObserver(recorder))
}

func newRequestAuditRetentionObserver(recorder managementAuditRecorder) func(context.Context, requestaudit.RetentionCleanupEvent) error {
	return func(ctx context.Context, event requestaudit.RetentionCleanupEvent) error {
		if recorder == nil {
			return nil
		}
		statusCode := http.StatusOK
		if !event.Success {
			statusCode = http.StatusInternalServerError
		}
		createdAt := event.OccurredAt
		if createdAt.IsZero() {
			createdAt = time.Now().UTC()
		}
		return recorder.RecordSync(ctx, &service.AuditLog{
			CreatedAt: createdAt, ActorRole: "system", AuthMethod: "system",
			Action: service.AuditActionRequestAuditRetentionCleanup,
			Method: "SYSTEM", Path: "/internal/request-audit/retention-cleanup", StatusCode: statusCode,
			Extra: map[string]any{
				"node_id": event.NodeID, "retention_days": event.RetentionDays,
				"deleted_indexes": event.DeletedIndexes, "deleted_files": event.DeletedFiles,
				"warning_count": event.WarningCount,
			},
		})
	}
}
