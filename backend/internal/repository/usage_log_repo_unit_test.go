//go:build unit

package repository

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestSafeDateFormat(t *testing.T) {
	tests := []struct {
		name        string
		granularity string
		expected    string
	}{
		// 合法值
		{"hour", "hour", "YYYY-MM-DD HH24:00"},
		{"day", "day", "YYYY-MM-DD"},
		{"week", "week", "IYYY-IW"},
		{"month", "month", "YYYY-MM"},

		// 非法值回退到默认
		{"空字符串", "", "YYYY-MM-DD"},
		{"未知粒度 year", "year", "YYYY-MM-DD"},
		{"未知粒度 minute", "minute", "YYYY-MM-DD"},

		// 恶意字符串
		{"SQL 注入尝试", "'; DROP TABLE users; --", "YYYY-MM-DD"},
		{"带引号", "day'", "YYYY-MM-DD"},
		{"带括号", "day)", "YYYY-MM-DD"},
		{"Unicode", "日", "YYYY-MM-DD"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := safeDateFormat(tc.granularity)
			require.Equal(t, tc.expected, got, "safeDateFormat(%q)", tc.granularity)
		})
	}
}

func TestBuildUsageLogBatchInsertQuery_UsesConflictDoNothing(t *testing.T) {
	log := &service.UsageLog{
		UserID:       1,
		APIKeyID:     2,
		AccountID:    3,
		RequestID:    "req-batch-no-update",
		Model:        "gpt-5",
		InputTokens:  10,
		OutputTokens: 5,
		TotalCost:    1.2,
		ActualCost:   1.2,
		CreatedAt:    time.Now().UTC(),
	}
	prepared := prepareUsageLogInsert(log)

	query, _ := buildUsageLogBatchInsertQuery([]string{usageLogBatchKey(log.RequestID, log.APIKeyID)}, map[string]usageLogInsertPrepared{
		usageLogBatchKey(log.RequestID, log.APIKeyID): prepared,
	})

	require.Contains(t, query, "ON CONFLICT (request_id, api_key_id) DO NOTHING")
	require.NotContains(t, strings.ToUpper(query), "DO UPDATE")
}

func TestPrepareUsageLogInsertPreservesSourceGroupID(t *testing.T) {
	sourceGroupID := int64(47)
	log := &service.UsageLog{
		GroupID:       int64PtrForUsageTest(31),
		SourceGroupID: &sourceGroupID,
		Model:         "gpt-5",
	}

	prepared := prepareUsageLogInsert(log)

	require.Equal(t, sql.NullInt64{Int64: sourceGroupID, Valid: true}, prepared.args[10])
	query, _ := buildUsageLogBatchInsertQuery(
		[]string{usageLogBatchKey("", 0)},
		map[string]usageLogInsertPrepared{usageLogBatchKey("", 0): prepared},
	)
	require.Contains(t, query, "upstream_model,\n\t\t\t\tupstream_response_model,\n\t\t\t\tupstream_model_mismatch,\n\t\t\t\tgroup_id,\n\t\t\t\tsource_group_id,\n\t\t\t\tsubscription_id")
}

func int64PtrForUsageTest(value int64) *int64 { return &value }

func TestScanUsageLogPreservesSourceGroupIDImmediatelyAfterGroupID(t *testing.T) {
	createdAt := time.Date(2026, time.August, 6, 12, 0, 0, 0, time.UTC)
	groupID := int64(31)
	sourceGroupID := int64(47)

	log, err := scanUsageLog(usageLogScannerStub{values: []any{
		int64(1),
		int64(2),
		int64(3),
		int64(4),
		sql.NullString{Valid: true, String: "req-source-group"},
		"gpt-5",
		sql.NullString{Valid: true, String: "gpt-5"},
		sql.NullString{},
		sql.NullString{},
		sql.NullBool{},
		sql.NullInt64{Valid: true, Int64: groupID},
		sql.NullInt64{Valid: true, Int64: sourceGroupID},
		sql.NullInt64{},
		0, 0, 0, 0, 0, 0,
		0, 0.0,
		0, 0.0,
		0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
		1.0,
		sql.NullFloat64{},
		int16(service.BillingTypeBalance),
		int16(service.RequestTypeSync),
		false,
		false,
		sql.NullInt64{},
		sql.NullInt64{},
		sql.NullString{},
		sql.NullString{},
		0,
		sql.NullString{},
		sql.NullString{},
		sql.NullString{},
		sql.NullString{},
		sql.NullString{},
		0,
		sql.NullString{},
		sql.NullInt64{},
		sql.NullString{}, // service_tier
		sql.NullString{}, // reasoning_effort
		sql.NullString{}, // requested_reasoning_effort
		sql.NullString{}, // inbound_endpoint
		sql.NullString{}, // upstream_endpoint
		false,
		false,
		sql.NullInt64{},
		sql.NullString{},
		sql.NullString{},
		sql.NullString{},
		sql.NullFloat64{},
		sql.NullString{},
		sql.NullString{}, // session_id
		false,            // native_compaction_v2
		0,                // cache_creation_30m_tokens
		0,                // cache_creation_12h_tokens
		createdAt,
	}})
	require.NoError(t, err)
	require.Contains(t, usageLogSelectColumns, "upstream_model, upstream_response_model, upstream_model_mismatch, group_id, source_group_id, subscription_id")
	require.Equal(t, &groupID, log.GroupID)
	require.Equal(t, &sourceGroupID, log.SourceGroupID)
}
