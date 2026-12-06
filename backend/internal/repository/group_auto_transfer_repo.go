package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

const groupAutoTransferAccountSchedulableSQL = `
	a.deleted_at IS NULL
	AND a.status = 'active'
	AND a.schedulable = TRUE
	AND (a.expires_at IS NULL OR a.expires_at > NOW() OR a.auto_pause_on_expired = FALSE)
	AND (a.rate_limit_reset_at IS NULL OR a.rate_limit_reset_at <= NOW())
	AND (a.overload_until IS NULL OR a.overload_until <= NOW())
	AND (a.temp_unschedulable_until IS NULL OR a.temp_unschedulable_until <= NOW())`

type groupAutoTransferRepository struct {
	client         *dbent.Client
	db             *sql.DB
	sql            sqlExecutor
	candidateIndex func(int) int
}

// NewGroupAutoTransferRepository constructs the PostgreSQL-backed automatic
// transfer configuration repository.
func NewGroupAutoTransferRepository(client *dbent.Client, db *sql.DB) service.GroupAutoTransferRepository {
	return newGroupAutoTransferRepositoryWithSQL(client, db)
}

func newGroupAutoTransferRepositoryWithSQL(client *dbent.Client, exec sqlExecutor) *groupAutoTransferRepository {
	repo := &groupAutoTransferRepository{client: client, sql: exec}
	if db, ok := exec.(*sql.DB); ok {
		repo.db = db
	}
	return repo
}

type groupAutoTransferTx struct {
	exec     sqlExecutor
	client   *dbent.Client
	commit   func() error
	rollback func() error
}

func (r *groupAutoTransferRepository) beginTx(ctx context.Context) (*groupAutoTransferTx, error) {
	if r == nil || r.db == nil {
		return nil, errors.New("group auto-transfer repository transaction database is not configured")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &groupAutoTransferTx{
		exec:     tx,
		commit:   tx.Commit,
		rollback: tx.Rollback,
	}, nil
}

func (r *groupAutoTransferRepository) beginEntTx(ctx context.Context) (*groupAutoTransferTx, error) {
	if r == nil || r.client == nil {
		return nil, errors.New("group auto-transfer repository transaction client is not configured")
	}
	tx, err := r.client.Tx(ctx)
	if err != nil {
		return nil, err
	}
	txClient := tx.Client()
	return &groupAutoTransferTx{
		exec:     txClient,
		client:   txClient,
		commit:   tx.Commit,
		rollback: tx.Rollback,
	}, nil
}

func lockGroupAutoTransfer(ctx context.Context, tx sqlExecutor, useGroupID int64) error {
	_, err := tx.ExecContext(ctx, `
		SELECT pg_advisory_xact_lock(
			hashtextextended('group-auto-transfer:' || $1::text, 0)
		)`, useGroupID)
	return err
}

type autoTransferGroupRow struct {
	ID       int64
	Platform string
}

type autoTransferBindingRow struct {
	ID         int64
	UseGroupID int64
	StandbyID  int64
	Enabled    bool
}

func (r *groupAutoTransferRepository) ReplaceConfig(ctx context.Context, useGroupID int64, enabled bool, standbyGroupIDs []int64, policy service.GroupAutoTransferPolicy) (err error) {
	if useGroupID <= 0 {
		return service.ErrGroupAutoTransferGroupNotFound
	}
	standbyGroupIDs, err = normalizeGroupIDs(standbyGroupIDs)
	if err != nil {
		return err
	}
	archiveGroupID := policy.ArchiveGroupID
	if archiveGroupID != nil {
		if *archiveGroupID <= 0 {
			return service.ErrGroupAutoTransferGroupIDInvalid
		}
		if *archiveGroupID == useGroupID {
			return service.ErrGroupAutoTransferArchiveConflict
		}
		for _, standbyID := range standbyGroupIDs {
			if standbyID == *archiveGroupID {
				return service.ErrGroupAutoTransferArchiveConflict
			}
		}
	}

	tx, err := r.beginTx(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.rollback()
		}
	}()

	if err = lockGroupAutoTransfer(ctx, tx.exec, useGroupID); err != nil {
		return err
	}

	allIDs := append([]int64{useGroupID}, standbyGroupIDs...)
	if archiveGroupID != nil {
		allIDs = append(allIDs, *archiveGroupID)
	}
	allIDs = uniqueSortedGroupIDs(allIDs)
	groups, err := lockAutoTransferGroups(ctx, tx.exec, allIDs)
	if err != nil {
		return err
	}
	useGroup, ok := groups[useGroupID]
	if !ok {
		return service.ErrGroupAutoTransferGroupNotFound
	}
	if useGroup.Platform == service.PlatformComposite {
		return service.ErrGroupAutoTransferCompositeNotAllowed
	}
	for _, standbyID := range standbyGroupIDs {
		standby, ok := groups[standbyID]
		if !ok {
			return service.ErrGroupAutoTransferGroupNotFound
		}
		if standbyID == useGroupID {
			return service.ErrGroupAutoTransferGroupConflict
		}
		if standby.Platform == service.PlatformComposite {
			return service.ErrGroupAutoTransferCompositeNotAllowed
		}
		if standby.Platform != useGroup.Platform {
			return service.ErrGroupAutoTransferPlatformConflict
		}
	}
	if archiveGroupID != nil {
		archiveGroup, ok := groups[*archiveGroupID]
		if !ok {
			return service.ErrGroupAutoTransferGroupNotFound
		}
		if archiveGroup.Platform == service.PlatformComposite {
			return service.ErrGroupAutoTransferCompositeNotAllowed
		}
		if archiveGroup.Platform != useGroup.Platform {
			return service.ErrGroupAutoTransferPlatformConflict
		}
	}

	bindings, err := lockAutoTransferBindings(ctx, tx.exec, allIDs)
	if err != nil {
		return err
	}
	if err := validateAutoTransferBindingRoles(useGroupID, standbyGroupIDs, archiveGroupID, bindings); err != nil {
		return err
	}
	if err := validateAutoTransferAccountMembership(ctx, tx.exec, allIDs); err != nil {
		return err
	}
	if err := validateAutoTransferSources(ctx, tx.exec, useGroupID, standbyGroupIDs); err != nil {
		return err
	}
	if err := backfillAutoTransferSources(ctx, tx.exec, useGroupID, standbyGroupIDs); err != nil {
		return err
	}
	if err := upsertAutoTransferBindings(ctx, tx.exec, useGroupID, enabled, standbyGroupIDs); err != nil {
		return err
	}
	if err := retireRemovedAutoTransferBindings(ctx, tx.exec, useGroupID, standbyGroupIDs, bindings); err != nil {
		return err
	}
	if err := upsertGroupAutoTransferPolicy(ctx, tx.exec, useGroupID, policy); err != nil {
		return err
	}
	if err = tx.commit(); err != nil {
		return err
	}
	return nil
}

func upsertGroupAutoTransferPolicy(ctx context.Context, exec sqlExecutor, useGroupID int64, policy service.GroupAutoTransferPolicy) error {
	conditions, err := json.Marshal(policy.EndConditions)
	if err != nil {
		return fmt.Errorf("marshal group auto-transfer end conditions: %w", err)
	}
	var archiveGroupID any
	if policy.ArchiveGroupID != nil {
		archiveGroupID = *policy.ArchiveGroupID
	}
	_, err = exec.ExecContext(ctx, `
		INSERT INTO group_auto_transfer_policies (
			use_group_id, archive_group_id, end_conditions, tie_window_seconds, created_at, updated_at
		) VALUES ($1, $2, $3::jsonb, $4, NOW(), NOW())
		ON CONFLICT (use_group_id) DO UPDATE SET
			archive_group_id = EXCLUDED.archive_group_id,
			end_conditions = EXCLUDED.end_conditions,
			tie_window_seconds = EXCLUDED.tie_window_seconds,
			updated_at = NOW()`, useGroupID, archiveGroupID, string(conditions), policy.TieWindowSeconds)
	return err
}

func normalizeGroupIDs(ids []int64) ([]int64, error) {
	seen := make(map[int64]struct{}, len(ids))
	result := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			return nil, service.ErrGroupAutoTransferGroupNotFound
		}
		if _, ok := seen[id]; ok {
			return nil, service.ErrGroupAutoTransferGroupConflict
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	return result, nil
}

func uniqueSortedGroupIDs(ids []int64) []int64 {
	seen := make(map[int64]struct{}, len(ids))
	result := make([]int64, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	return result
}

func lockAutoTransferGroups(ctx context.Context, tx sqlExecutor, groupIDs []int64) (map[int64]autoTransferGroupRow, error) {
	result := make(map[int64]autoTransferGroupRow, len(groupIDs))
	if len(groupIDs) == 0 {
		return result, nil
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT id, platform
		FROM groups
		WHERE id = ANY($1) AND deleted_at IS NULL
		ORDER BY id
		FOR UPDATE`, pq.Array(groupIDs))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var row autoTransferGroupRow
		if err := rows.Scan(&row.ID, &row.Platform); err != nil {
			return nil, err
		}
		result[row.ID] = row
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func lockAutoTransferBindings(ctx context.Context, tx sqlExecutor, groupIDs []int64) ([]autoTransferBindingRow, error) {
	if len(groupIDs) == 0 {
		return nil, nil
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT id, use_group_id, standby_group_id, enabled
		FROM group_auto_transfer_bindings
		WHERE use_group_id = ANY($1) OR standby_group_id = ANY($1)
		ORDER BY id
		FOR UPDATE`, pq.Array(groupIDs))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var result []autoTransferBindingRow
	for rows.Next() {
		var row autoTransferBindingRow
		if err := rows.Scan(&row.ID, &row.UseGroupID, &row.StandbyID, &row.Enabled); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func validateAutoTransferBindingRoles(useGroupID int64, standbyGroupIDs []int64, archiveGroupID *int64, bindings []autoTransferBindingRow) error {
	desired := make(map[int64]struct{}, len(standbyGroupIDs))
	for _, id := range standbyGroupIDs {
		desired[id] = struct{}{}
	}
	for _, binding := range bindings {
		if binding.StandbyID == useGroupID {
			return service.ErrGroupAutoTransferRoleConflict
		}
		if archiveGroupID != nil && (binding.UseGroupID == *archiveGroupID || binding.StandbyID == *archiveGroupID) {
			return service.ErrGroupAutoTransferRoleConflict
		}
		if binding.UseGroupID == useGroupID {
			continue
		}
		if _, ok := desired[binding.StandbyID]; ok {
			return service.ErrGroupAutoTransferStandbyAlreadyBound
		}
		if _, ok := desired[binding.UseGroupID]; ok {
			return service.ErrGroupAutoTransferRoleConflict
		}
	}
	return nil
}

func validateAutoTransferAccountMembership(ctx context.Context, tx sqlExecutor, groupIDs []int64) error {
	if len(groupIDs) == 0 {
		return nil
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT ag.account_id
		FROM account_groups ag
		WHERE ag.account_id IN (
			SELECT DISTINCT account_id FROM account_groups WHERE group_id = ANY($1)
		)
		GROUP BY ag.account_id
		HAVING COUNT(*) <> 1`, pq.Array(groupIDs))
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		return service.ErrGroupAutoTransferAccountMultiGroup
	}
	return rows.Err()
}

func validateAutoTransferSources(ctx context.Context, tx sqlExecutor, useGroupID int64, standbyGroupIDs []int64) error {
	groupIDs := append([]int64{useGroupID}, standbyGroupIDs...)
	allowedUseSources := make(map[int64]struct{}, len(groupIDs))
	for _, id := range groupIDs {
		allowedUseSources[id] = struct{}{}
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT ag.group_id, a.source_group_id
		FROM account_groups ag
		JOIN accounts a ON a.id = ag.account_id
		WHERE ag.group_id = ANY($1)`, pq.Array(groupIDs))
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var currentGroupID int64
		var sourceGroupID *int64
		if err := rows.Scan(&currentGroupID, &sourceGroupID); err != nil {
			return err
		}
		if sourceGroupID == nil {
			continue
		}
		if currentGroupID == useGroupID {
			if _, ok := allowedUseSources[*sourceGroupID]; !ok {
				return service.ErrGroupAutoTransferSourceConflict
			}
			continue
		}
		if *sourceGroupID != currentGroupID {
			return service.ErrGroupAutoTransferSourceConflict
		}
	}
	return rows.Err()
}

func backfillAutoTransferSources(ctx context.Context, tx sqlExecutor, useGroupID int64, standbyGroupIDs []int64) error {
	groupIDs := append([]int64{useGroupID}, standbyGroupIDs...)
	_, err := tx.ExecContext(ctx, `
		UPDATE accounts a
		SET source_group_id = ag.group_id
		FROM account_groups ag
		WHERE ag.account_id = a.id
		  AND ag.group_id = ANY($1)
		  AND a.source_group_id IS NULL`, pq.Array(groupIDs))
	return err
}

func upsertAutoTransferBindings(ctx context.Context, tx sqlExecutor, useGroupID int64, enabled bool, standbyGroupIDs []int64) error {
	for _, standbyID := range standbyGroupIDs {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO group_auto_transfer_bindings (use_group_id, standby_group_id, enabled)
			VALUES ($1, $2, $3)
			ON CONFLICT (use_group_id, standby_group_id)
			DO UPDATE SET enabled = EXCLUDED.enabled, updated_at = NOW()`,
			useGroupID, standbyID, enabled); err != nil {
			return translateGroupAutoTransferPersistenceError(err)
		}
	}
	return nil
}

func retireRemovedAutoTransferBindings(ctx context.Context, tx sqlExecutor, useGroupID int64, standbyGroupIDs []int64, existing []autoTransferBindingRow) error {
	desired := make(map[int64]struct{}, len(standbyGroupIDs))
	for _, id := range standbyGroupIDs {
		desired[id] = struct{}{}
	}
	for _, binding := range existing {
		if binding.UseGroupID != useGroupID {
			continue
		}
		if _, ok := desired[binding.StandbyID]; ok {
			continue
		}
		referenced, err := autoTransferGroupHasReferences(ctx, tx, binding.StandbyID)
		if err != nil {
			return err
		}
		if referenced {
			if _, err := tx.ExecContext(ctx, `UPDATE group_auto_transfer_bindings SET enabled = FALSE, updated_at = NOW() WHERE id = $1`, binding.ID); err != nil {
				return err
			}
			continue
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM group_auto_transfer_bindings WHERE id = $1`, binding.ID); err != nil {
			return err
		}
	}
	return nil
}

func autoTransferGroupHasReferences(ctx context.Context, tx sqlExecutor, groupID int64) (bool, error) {
	var referenced bool
	err := scanSingleRow(ctx, tx, `
		SELECT EXISTS (
			SELECT 1 FROM accounts WHERE source_group_id = $1
			UNION ALL
			SELECT 1 FROM usage_logs WHERE source_group_id = $1
			UNION ALL
			SELECT 1 FROM group_account_transfer_batches WHERE source_group_id = $1
		)`, []any{groupID}, &referenced)
	return referenced, err
}

func translateGroupAutoTransferPersistenceError(err error) error {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code == "23505" && strings.Contains(string(pqErr.Constraint), "standby") {
		return service.ErrGroupAutoTransferStandbyAlreadyBound
	}
	return err
}

func (r *groupAutoTransferRepository) GetConfig(ctx context.Context, useGroupID int64) (*service.GroupAutoTransferConfig, error) {
	exec, err := r.executor()
	if err != nil {
		return nil, err
	}
	var exists bool
	if err := scanSingleRow(ctx, exec,
		"SELECT EXISTS (SELECT 1 FROM groups WHERE id = $1 AND deleted_at IS NULL)",
		[]any{useGroupID}, &exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, service.ErrGroupAutoTransferGroupNotFound
	}

	policy := service.DefaultGroupAutoTransferPolicy()
	var conditionsJSON string
	var archiveGroupID sql.NullInt64
	err = scanSingleRow(ctx, exec, `
		SELECT archive_group_id, end_conditions::text, tie_window_seconds
		FROM group_auto_transfer_policies
		WHERE use_group_id = $1`, []any{useGroupID}, &archiveGroupID, &conditionsJSON, &policy.TieWindowSeconds)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if err == nil {
		policy.ArchiveGroupID = groupAutoTransferNullInt64Ptr(archiveGroupID)
		if err := json.Unmarshal([]byte(conditionsJSON), &policy.EndConditions); err != nil {
			return nil, fmt.Errorf("decode group auto-transfer end conditions: %w", err)
		}
	}

	rows, err := exec.QueryContext(ctx, `
		SELECT b.standby_group_id, g.name, b.enabled
		FROM group_auto_transfer_bindings b
		JOIN groups g ON g.id = b.standby_group_id AND g.deleted_at IS NULL
		WHERE b.use_group_id = $1
		ORDER BY b.id`, useGroupID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	config := &service.GroupAutoTransferConfig{
		UseGroupID:       useGroupID,
		ArchiveGroupID:   policy.ArchiveGroupID,
		EndConditions:    policy.EndConditions,
		TieWindowSeconds: policy.TieWindowSeconds,
	}
	for rows.Next() {
		var standby service.GroupAutoTransferStandby
		if err := rows.Scan(&standby.GroupID, &standby.GroupName, &standby.Enabled); err != nil {
			return nil, err
		}
		standby.IsBound = true
		standby.BoundUseGroupID = int64Ptr(useGroupID)
		if standby.Enabled {
			config.Enabled = true
		}
		if err := r.loadAutoTransferAccountCounts(ctx, exec, &standby); err != nil {
			return nil, err
		}
		config.StandbyGroups = append(config.StandbyGroups, standby)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return config, nil
}

func (r *groupAutoTransferRepository) loadAutoTransferAccountCounts(ctx context.Context, exec sqlExecutor, standby *service.GroupAutoTransferStandby) error {
	if standby == nil {
		return nil
	}
	var total, schedulable int
	if err := scanSingleRow(ctx, exec, fmt.Sprintf(`
		SELECT COUNT(*), COUNT(*) FILTER (WHERE %s)
		FROM account_groups ag
		JOIN accounts a ON a.id = ag.account_id AND a.deleted_at IS NULL
		WHERE ag.group_id = $1`, groupAutoTransferAccountSchedulableSQL),
		[]any{standby.GroupID}, &total, &schedulable); err != nil {
		return err
	}
	standby.TotalAccountCount = total
	standby.SchedulableAccountCount = schedulable
	standby.NeedsReplenishment = total == 0
	return nil
}

func (r *groupAutoTransferRepository) ListGroupRoles(ctx context.Context, groupIDs []int64) (map[int64]service.GroupAutoTransferGroupStatus, error) {
	ids, err := normalizeGroupIDs(groupIDs)
	if err != nil {
		return nil, err
	}
	result := make(map[int64]service.GroupAutoTransferGroupStatus, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	exec, err := r.executor()
	if err != nil {
		return nil, err
	}
	rows, err := exec.QueryContext(ctx, "SELECT id FROM groups WHERE id = ANY($1) AND deleted_at IS NULL", pq.Array(ids))
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		result[id] = service.GroupAutoTransferGroupStatus{GroupID: id, Role: service.GroupAutoTransferRoleNone}
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if len(result) != len(ids) {
		return nil, service.ErrGroupAutoTransferGroupNotFound
	}

	bindingRows, err := exec.QueryContext(ctx, `
		SELECT use_group_id, standby_group_id, enabled
		FROM group_auto_transfer_bindings
		WHERE use_group_id = ANY($1) OR standby_group_id = ANY($1)`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	for bindingRows.Next() {
		var useID, standbyID int64
		var enabled bool
		if err := bindingRows.Scan(&useID, &standbyID, &enabled); err != nil {
			_ = bindingRows.Close()
			return nil, err
		}
		if status, ok := result[useID]; ok {
			status.Role = service.GroupAutoTransferRoleUse
			if enabled {
				status.StandbyCount++
			}
			result[useID] = status
		}
		if status, ok := result[standbyID]; ok {
			status.Role = service.GroupAutoTransferRoleStandby
			status.UseGroupID = int64Ptr(useID)
			status.BoundUseGroupID = int64Ptr(useID)
			result[standbyID] = status
		}
	}
	if err := bindingRows.Close(); err != nil {
		return nil, err
	}

	counts, err := loadAutoTransferGroupCounts(ctx, exec, ids)
	if err != nil {
		return nil, err
	}
	for id, count := range counts {
		status := result[id]
		status.NeedsReplenishment = status.Role == service.GroupAutoTransferRoleStandby && count == 0
		result[id] = status
	}
	return result, nil
}

func loadAutoTransferGroupCounts(ctx context.Context, exec sqlExecutor, groupIDs []int64) (map[int64]int, error) {
	counts := make(map[int64]int, len(groupIDs))
	rows, err := exec.QueryContext(ctx, `
		SELECT ag.group_id, COUNT(*)
		FROM account_groups ag
		JOIN accounts a ON a.id = ag.account_id AND a.deleted_at IS NULL
		WHERE ag.group_id = ANY($1)
		GROUP BY ag.group_id`, pq.Array(groupIDs))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id int64
		var count int
		if err := rows.Scan(&id, &count); err != nil {
			return nil, err
		}
		counts[id] = count
	}
	return counts, rows.Err()
}

func (r *groupAutoTransferRepository) AssertGroupDeletable(ctx context.Context, groupID int64) error {
	exec, err := r.executor()
	if err != nil {
		return err
	}
	var referenced bool
	if err := scanSingleRow(ctx, exec, `
		SELECT EXISTS (
			SELECT 1 FROM group_auto_transfer_bindings WHERE use_group_id = $1 OR standby_group_id = $1
			UNION ALL SELECT 1 FROM group_auto_transfer_policies WHERE use_group_id = $1 OR archive_group_id = $1
			UNION ALL SELECT 1 FROM accounts WHERE source_group_id = $1
			UNION ALL SELECT 1 FROM usage_logs WHERE source_group_id = $1
			UNION ALL SELECT 1 FROM group_account_transfer_batches WHERE source_group_id = $1 OR target_group_id = $1
		)`, []any{groupID}, &referenced); err != nil {
		return err
	}
	if referenced {
		return service.ErrGroupAutoTransferGroupReferenced
	}
	return nil
}

func (r *groupAutoTransferRepository) ListGroupAccounts(ctx context.Context, groupID int64) ([]service.Account, error) {
	if r == nil || r.client == nil {
		return nil, errors.New("group auto-transfer repository account client is not configured")
	}
	return newAccountRepositoryWithSQL(r.client, r.sql, nil).ListByGroup(ctx, groupID)
}

func (r *groupAutoTransferRepository) TryTransfer(ctx context.Context, input service.GroupAutoTransferAttempt, evaluator service.InventorySchedulabilityEvaluator) (outcome *service.GroupAutoTransferOutcome, err error) {
	if input.UseGroupID <= 0 {
		return nil, service.ErrGroupAutoTransferGroupNotFound
	}
	if evaluator == nil {
		return nil, errors.New("group auto-transfer schedulability evaluator is not configured")
	}
	tx, err := r.beginEntTx(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = tx.rollback()
		}
	}()

	if err = lockGroupAutoTransfer(ctx, tx.exec, input.UseGroupID); err != nil {
		return nil, err
	}
	var groupExists bool
	if err = scanSingleRow(ctx, tx.exec, `
		SELECT EXISTS (SELECT 1 FROM groups WHERE id = $1 AND deleted_at IS NULL)`,
		[]any{input.UseGroupID}, &groupExists); err != nil {
		return nil, err
	}
	if !groupExists {
		return nil, service.ErrGroupAutoTransferGroupNotFound
	}
	policy, err := loadGroupAutoTransferPolicy(ctx, tx.exec, input.UseGroupID)
	if err != nil {
		return nil, err
	}
	activeBatchID, hasActiveBatch, err := loadActiveGroupAutoTransferBatchID(ctx, tx.exec, input.UseGroupID)
	if err != nil {
		return nil, err
	}

	standbyGroupIDs, err := loadEnabledStandbyGroupsForTransfer(ctx, tx.exec, input.UseGroupID)
	if err != nil {
		return nil, err
	}
	if len(standbyGroupIDs) == 0 {
		outcome = &service.GroupAutoTransferOutcome{TargetGroupID: input.UseGroupID, SkipReason: "disabled"}
		if err = tx.commit(); err != nil {
			return nil, err
		}
		return outcome, nil
	}

	accountRepo := newAccountRepositoryWithSQL(tx.client, tx.exec, nil)
	useAccounts, err := accountRepo.queryAccountsByGroup(ctx, input.UseGroupID, accountGroupQueryOptions{})
	if err != nil {
		return nil, err
	}
	useSchedulableIDs, err := evaluator.SchedulableAccountIDs(ctx, useAccounts)
	if err != nil {
		return nil, err
	}
	if hasSchedulableAccount(useAccounts, useSchedulableIDs) {
		outcome = &service.GroupAutoTransferOutcome{TargetGroupID: input.UseGroupID, SkipReason: "target_has_schedulable_accounts"}
		if err = tx.commit(); err != nil {
			return nil, err
		}
		return outcome, nil
	}
	targetState := buildGroupAutoTransferBatchState(useAccounts, useSchedulableIDs, time.Now())

	candidates := make([]groupAutoTransferCandidate, 0, len(standbyGroupIDs))
	for _, standbyGroupID := range standbyGroupIDs {
		accounts, loadErr := accountRepo.queryAccountsByGroup(ctx, standbyGroupID, accountGroupQueryOptions{})
		if loadErr != nil {
			return nil, loadErr
		}
		schedulableIDs, evalErr := evaluator.SchedulableAccountIDs(ctx, accounts)
		if evalErr != nil {
			return nil, evalErr
		}
		earliestCreatedAt, hasAccounts := earliestGroupAutoTransferAccountCreatedAt(accounts)
		if hasAccounts && hasSchedulableAccount(accounts, schedulableIDs) {
			candidates = append(candidates, groupAutoTransferCandidate{
				groupID:                  standbyGroupID,
				earliestAccountCreatedAt: earliestCreatedAt,
			})
		}
	}
	if len(candidates) == 0 {
		if err := closeGroupAutoTransferBatch(ctx, tx.exec, activeBatchID, hasActiveBatch, policy, targetState, false); err != nil {
			return nil, err
		}
		outcome = &service.GroupAutoTransferOutcome{TargetGroupID: input.UseGroupID, SkipReason: "no_candidate"}
		if err = tx.commit(); err != nil {
			return nil, err
		}
		return outcome, nil
	}

	selected, ok := selectGroupAutoTransferCandidate(candidates, time.Duration(policy.TieWindowSeconds)*time.Second, r.candidateIndex)
	if !ok {
		return nil, errors.New("group auto-transfer candidate selection returned no candidate")
	}
	lockedAccounts, err := lockTransferGroupAccounts(ctx, tx.exec, selected.groupID)
	if err != nil {
		return nil, err
	}
	if len(lockedAccounts) == 0 {
		if err := closeGroupAutoTransferBatch(ctx, tx.exec, activeBatchID, hasActiveBatch, policy, targetState, false); err != nil {
			return nil, err
		}
		outcome = &service.GroupAutoTransferOutcome{TargetGroupID: input.UseGroupID, SkipReason: "source_empty"}
		if err = tx.commit(); err != nil {
			return nil, err
		}
		return outcome, nil
	}
	freshSourceAccounts, err := accountRepo.queryAccountsByGroup(ctx, selected.groupID, accountGroupQueryOptions{})
	if err != nil {
		return nil, err
	}
	freshSchedulableIDs, err := evaluator.SchedulableAccountIDs(ctx, freshSourceAccounts)
	if err != nil {
		return nil, err
	}
	if !hasSchedulableAccount(freshSourceAccounts, freshSchedulableIDs) {
		if err := closeGroupAutoTransferBatch(ctx, tx.exec, activeBatchID, hasActiveBatch, policy, targetState, false); err != nil {
			return nil, err
		}
		outcome = &service.GroupAutoTransferOutcome{TargetGroupID: input.UseGroupID, SkipReason: "source_no_longer_schedulable"}
		if err = tx.commit(); err != nil {
			return nil, err
		}
		return outcome, nil
	}
	for _, locked := range lockedAccounts {
		if locked.sourceGroupID != nil && *locked.sourceGroupID != selected.groupID {
			return nil, service.ErrGroupAutoTransferSourceConflict
		}
	}
	if err := closeGroupAutoTransferBatch(ctx, tx.exec, activeBatchID, hasActiveBatch, policy, targetState, true); err != nil {
		return nil, err
	}
	if policy.ArchiveGroupID != nil {
		if err := archiveUseGroupAccountsForAutoTransferRotation(ctx, tx.exec, input.UseGroupID, *policy.ArchiveGroupID); err != nil {
			return nil, err
		}
	}

	triggerReason := strings.TrimSpace(input.TriggerReason)
	if triggerReason == "" {
		triggerReason = service.GroupAutoTransferReasonNoSchedulableAccounts
	}
	triggerRequestID := strings.TrimSpace(input.TriggerRequestID)
	var triggerRequestIDValue any
	if triggerRequestID != "" {
		triggerRequestIDValue = triggerRequestID
	}
	var batchID int64
	if err = scanSingleRow(ctx, tx.exec, `
		INSERT INTO group_account_transfer_batches
			(source_group_id, target_group_id, trigger_request_id, trigger_reason, account_count, started_at, lifecycle_status)
		VALUES ($1, $2, $3, $4, $5, NOW(), $6)
		RETURNING id`,
		[]any{selected.groupID, input.UseGroupID, triggerRequestIDValue, triggerReason, len(lockedAccounts), service.GroupAutoTransferBatchLifecycleActive}, &batchID); err != nil {
		return nil, err
	}

	if _, err = tx.exec.ExecContext(ctx, `
		DELETE FROM account_groups
		WHERE group_id = $1 AND account_id = ANY($2)`, selected.groupID, pq.Array(transferAccountIDs(lockedAccounts))); err != nil {
		return nil, err
	}
	for _, locked := range lockedAccounts {
		if _, err = tx.exec.ExecContext(ctx, `
			INSERT INTO account_groups (account_id, group_id, priority, created_at)
			VALUES ($1, $2, $3, NOW())`, locked.accountID, input.UseGroupID, locked.priority); err != nil {
			return nil, err
		}
		if _, err = tx.exec.ExecContext(ctx, `
			UPDATE accounts
			SET source_group_id = COALESCE(source_group_id, $2)
			WHERE id = $1`, locked.accountID, selected.groupID); err != nil {
			return nil, err
		}
		if _, err = tx.exec.ExecContext(ctx, `
			INSERT INTO group_account_transfer_items
				(batch_id, account_id, source_priority, target_priority)
			VALUES ($1, $2, $3, $4)`, batchID, locked.accountID, locked.priority, locked.priority); err != nil {
			return nil, err
		}
	}
	if err = enqueueSchedulerOutbox(ctx, tx.exec, service.SchedulerOutboxEventGroupChanged, nil, &selected.groupID, nil); err != nil {
		return nil, err
	}
	if err = enqueueSchedulerOutbox(ctx, tx.exec, service.SchedulerOutboxEventGroupChanged, nil, &input.UseGroupID, nil); err != nil {
		return nil, err
	}
	if policy.ArchiveGroupID != nil {
		if err = enqueueSchedulerOutbox(ctx, tx.exec, service.SchedulerOutboxEventGroupChanged, nil, policy.ArchiveGroupID, nil); err != nil {
			return nil, err
		}
	}

	if err = tx.commit(); err != nil {
		return nil, err
	}
	return &service.GroupAutoTransferOutcome{
		Transferred:   true,
		BatchID:       batchID,
		SourceGroupID: selected.groupID,
		TargetGroupID: input.UseGroupID,
		AccountCount:  len(lockedAccounts),
	}, nil
}

type groupAutoTransferCandidate struct {
	groupID                  int64
	earliestAccountCreatedAt time.Time
}

type groupAutoTransferBatchClosure struct {
	close  bool
	status string
	reason string
}

func buildGroupAutoTransferBatchState(accounts []service.Account, schedulableIDs map[int64]struct{}, now time.Time) service.GroupAutoTransferBatchState {
	if len(accounts) == 0 {
		return service.GroupAutoTransferBatchState{}
	}
	state := service.GroupAutoTransferBatchState{
		AllRateLimited:       true,
		AllOverloaded:        true,
		AllTempCooling:       true,
		AllDisabledOrExpired: true,
		AllUnschedulable:     !hasSchedulableAccount(accounts, schedulableIDs),
	}
	for i := range accounts {
		account := &accounts[i]
		state.AllRateLimited = state.AllRateLimited && account.RateLimitResetAt != nil && now.Before(*account.RateLimitResetAt)
		state.AllOverloaded = state.AllOverloaded && account.OverloadUntil != nil && now.Before(*account.OverloadUntil)
		state.AllTempCooling = state.AllTempCooling && account.TempUnschedulableUntil != nil && now.Before(*account.TempUnschedulableUntil)
		expired := account.AutoPauseOnExpired && account.ExpiresAt != nil && !now.Before(*account.ExpiresAt)
		state.AllDisabledOrExpired = state.AllDisabledOrExpired && (account.Status == service.StatusDisabled || expired)
	}
	return state
}

func decideGroupAutoTransferBatchClosure(policy service.GroupAutoTransferPolicy, state service.GroupAutoTransferBatchState, replacing bool) groupAutoTransferBatchClosure {
	if condition, matched := service.MatchGroupAutoTransferEndCondition(policy.EndConditions, state); matched {
		return groupAutoTransferBatchClosure{
			close:  true,
			status: service.GroupAutoTransferBatchLifecycleEnded,
			reason: string(condition),
		}
	}
	if replacing {
		return groupAutoTransferBatchClosure{
			close:  true,
			status: service.GroupAutoTransferBatchLifecycleSuperseded,
			reason: service.GroupAutoTransferEndReasonReplacement,
		}
	}
	return groupAutoTransferBatchClosure{}
}

func loadActiveGroupAutoTransferBatchID(ctx context.Context, exec sqlExecutor, useGroupID int64) (int64, bool, error) {
	var batchID int64
	err := scanSingleRow(ctx, exec, `
		SELECT id
		FROM group_account_transfer_batches
		WHERE target_group_id = $1 AND lifecycle_status = $2
		ORDER BY started_at DESC, id DESC
		LIMIT 1
		FOR UPDATE`, []any{useGroupID, service.GroupAutoTransferBatchLifecycleActive}, &batchID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return batchID, true, nil
}

func closeGroupAutoTransferBatch(
	ctx context.Context,
	exec sqlExecutor,
	batchID int64,
	hasActiveBatch bool,
	policy service.GroupAutoTransferPolicy,
	state service.GroupAutoTransferBatchState,
	replacing bool,
) error {
	if !hasActiveBatch {
		return nil
	}
	decision := decideGroupAutoTransferBatchClosure(policy, state, replacing)
	if !decision.close {
		return nil
	}
	result, err := exec.ExecContext(ctx, `
		UPDATE group_account_transfer_batches
		SET lifecycle_status = $2, ended_at = NOW(), end_reason = $3
		WHERE id = $1 AND lifecycle_status = $4`,
		batchID, decision.status, decision.reason, service.GroupAutoTransferBatchLifecycleActive)
	if err != nil {
		return err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if updated != 1 {
		return fmt.Errorf("close active group auto-transfer batch %d: updated %d rows", batchID, updated)
	}
	return nil
}

func archiveUseGroupAccountsForAutoTransferRotation(ctx context.Context, exec sqlExecutor, useGroupID, archiveGroupID int64) error {
	if useGroupID == archiveGroupID {
		return service.ErrGroupAutoTransferArchiveConflict
	}
	_, err := exec.ExecContext(ctx, `
		WITH moved AS (
			DELETE FROM account_groups
			WHERE group_id = $1
			RETURNING account_id, priority
		)
		INSERT INTO account_groups (account_id, group_id, priority, created_at)
		SELECT account_id, $2, priority, NOW()
		FROM moved
		ON CONFLICT (account_id, group_id) DO UPDATE SET
			priority = EXCLUDED.priority`, useGroupID, archiveGroupID)
	return err
}

func earliestGroupAutoTransferAccountCreatedAt(accounts []service.Account) (time.Time, bool) {
	if len(accounts) == 0 {
		return time.Time{}, false
	}
	earliest := accounts[0].CreatedAt
	for i := 1; i < len(accounts); i++ {
		if accounts[i].CreatedAt.Before(earliest) {
			earliest = accounts[i].CreatedAt
		}
	}
	return earliest, true
}

func selectGroupAutoTransferCandidate(candidates []groupAutoTransferCandidate, tieWindow time.Duration, pickIndex func(int) int) (groupAutoTransferCandidate, bool) {
	if len(candidates) == 0 {
		return groupAutoTransferCandidate{}, false
	}
	if tieWindow < 0 {
		tieWindow = 0
	}
	earliest := candidates[0].earliestAccountCreatedAt
	for i := 1; i < len(candidates); i++ {
		if candidates[i].earliestAccountCreatedAt.Before(earliest) {
			earliest = candidates[i].earliestAccountCreatedAt
		}
	}
	threshold := earliest.Add(tieWindow)
	pool := make([]groupAutoTransferCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		if !candidate.earliestAccountCreatedAt.After(threshold) {
			pool = append(pool, candidate)
		}
	}
	if pickIndex == nil {
		pickIndex = rand.Intn
	}
	return pool[pickIndex(len(pool))], true
}

func loadGroupAutoTransferPolicy(ctx context.Context, exec sqlExecutor, useGroupID int64) (service.GroupAutoTransferPolicy, error) {
	policy := service.DefaultGroupAutoTransferPolicy()
	var conditionsJSON string
	var archiveGroupID sql.NullInt64
	err := scanSingleRow(ctx, exec, `
		SELECT
			(SELECT archive_group_id FROM group_auto_transfer_policies WHERE use_group_id = $1),
			COALESCE((SELECT end_conditions::text FROM group_auto_transfer_policies WHERE use_group_id = $1), '[]'),
			COALESCE((SELECT tie_window_seconds FROM group_auto_transfer_policies WHERE use_group_id = $1), $2)`,
		[]any{useGroupID, service.DefaultGroupAutoTransferTieWindowSeconds}, &archiveGroupID, &conditionsJSON, &policy.TieWindowSeconds)
	if err != nil {
		return service.GroupAutoTransferPolicy{}, err
	}
	policy.ArchiveGroupID = groupAutoTransferNullInt64Ptr(archiveGroupID)
	if err := json.Unmarshal([]byte(conditionsJSON), &policy.EndConditions); err != nil {
		return service.GroupAutoTransferPolicy{}, fmt.Errorf("decode group auto-transfer policy: %w", err)
	}
	return policy, nil
}

func loadEnabledStandbyGroupsForTransfer(ctx context.Context, exec sqlExecutor, useGroupID int64) ([]int64, error) {
	rows, err := exec.QueryContext(ctx, `
		SELECT standby_group_id
		FROM group_auto_transfer_bindings
		WHERE use_group_id = $1 AND enabled = TRUE
		ORDER BY id
		FOR UPDATE`, useGroupID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func hasSchedulableAccount(accounts []service.Account, ids map[int64]struct{}) bool {
	for _, account := range accounts {
		if _, ok := ids[account.ID]; ok {
			return true
		}
	}
	return false
}

type transferGroupAccount struct {
	accountID     int64
	priority      int
	sourceGroupID *int64
}

func lockTransferGroupAccounts(ctx context.Context, exec sqlExecutor, groupID int64) ([]transferGroupAccount, error) {
	rows, err := exec.QueryContext(ctx, `
		SELECT account_id, priority
		FROM account_groups
		WHERE group_id = $1
		ORDER BY account_id
		FOR UPDATE`, groupID)
	if err != nil {
		return nil, err
	}
	var accounts []transferGroupAccount
	for rows.Next() {
		var account transferGroupAccount
		if err := rows.Scan(&account.accountID, &account.priority); err != nil {
			return nil, err
		}
		accounts = append(accounts, account)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if len(accounts) == 0 {
		return accounts, nil
	}
	accountIndex := make(map[int64]int, len(accounts))
	for i := range accounts {
		accountIndex[accounts[i].accountID] = i
	}
	rows, err = exec.QueryContext(ctx, `
		SELECT id, source_group_id
		FROM accounts
		WHERE id = ANY($1)
		ORDER BY id
		FOR UPDATE`, pq.Array(transferAccountIDs(accounts)))
	if err != nil {
		return nil, err
	}
	lockedAccountCount := 0
	for rows.Next() {
		var accountID int64
		var sourceGroupID sql.NullInt64
		if err := rows.Scan(&accountID, &sourceGroupID); err != nil {
			_ = rows.Close()
			return nil, err
		}
		index, ok := accountIndex[accountID]
		if !ok {
			_ = rows.Close()
			return nil, service.ErrGroupAutoTransferSourceConflict
		}
		if sourceGroupID.Valid {
			source := sourceGroupID.Int64
			accounts[index].sourceGroupID = &source
		}
		lockedAccountCount++
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if lockedAccountCount != len(accounts) {
		return nil, service.ErrGroupAutoTransferSourceConflict
	}

	rows, err = exec.QueryContext(ctx, `
		SELECT account_id
		FROM account_groups
		WHERE account_id = ANY($1)
		GROUP BY account_id
		HAVING COUNT(*) <> 1`, pq.Array(transferAccountIDs(accounts)))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		return nil, service.ErrGroupAutoTransferAccountMultiGroup
	}
	return accounts, rows.Err()
}

func transferAccountIDs(accounts []transferGroupAccount) []int64 {
	ids := make([]int64, 0, len(accounts))
	for _, account := range accounts {
		ids = append(ids, account.accountID)
	}
	return ids
}

func (r *groupAutoTransferRepository) ListHistory(ctx context.Context, groupID int64, page, pageSize int) ([]service.GroupAccountTransferBatch, int64, error) {
	exec, err := r.executor()
	if err != nil {
		return nil, 0, err
	}
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	var total int64
	if err := scanSingleRow(ctx, exec, `
		SELECT COUNT(*) FROM group_account_transfer_batches
		WHERE source_group_id = $1 OR target_group_id = $1`, []any{groupID}, &total); err != nil {
		return nil, 0, err
	}
	offset := (page - 1) * pageSize
	rows, err := exec.QueryContext(ctx, `
		SELECT id, source_group_id, target_group_id, trigger_request_id,
		       trigger_reason, account_count, created_at
		FROM group_account_transfer_batches
		WHERE source_group_id = $1 OR target_group_id = $1
		ORDER BY created_at DESC, id DESC
		LIMIT $2 OFFSET $3`, groupID, pageSize, offset)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()
	var batches []service.GroupAccountTransferBatch
	for rows.Next() {
		var batch service.GroupAccountTransferBatch
		if err := rows.Scan(&batch.ID, &batch.SourceGroupID, &batch.TargetGroupID, &batch.TriggerRequestID, &batch.TriggerReason, &batch.AccountCount, &batch.CreatedAt); err != nil {
			return nil, 0, err
		}
		batches = append(batches, batch)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return batches, total, nil
}

func (r *groupAutoTransferRepository) GetOperationsOverview(ctx context.Context, useGroupID int64, window service.GroupAutoTransferOperationWindow, sourceGroupID *int64) (*service.GroupAutoTransferOperationsOverview, error) {
	exec, err := r.executor()
	if err != nil {
		return nil, err
	}
	overview := &service.GroupAutoTransferOperationsOverview{Window: window}
	sourceArg := groupAutoTransferSourceGroupArg(sourceGroupID)
	if err := scanSingleRow(ctx, exec, `
		WITH scoped_batches AS (
			SELECT
				b.id,
				b.target_group_id,
				GREATEST(b.started_at, $2::timestamptz) AS usage_start,
				LEAST(COALESCE(b.ended_at, $4::timestamptz), $3::timestamptz) AS usage_end
			FROM group_account_transfer_batches b
			WHERE b.target_group_id = $1
			  AND b.started_at < $3
			  AND COALESCE(b.ended_at, $4::timestamptz) > $2
			  AND ($5::bigint IS NULL OR b.source_group_id = $5::bigint)
		),
		daily_usage AS (
			SELECT
				COUNT(ul.id) AS request_count,
				COALESCE(SUM(ul.input_tokens + ul.output_tokens + ul.cache_creation_tokens + ul.cache_read_tokens), 0) AS total_tokens,
				COALESCE(SUM(COALESCE(ul.actual_cost, 0)), 0) AS actual_cost
			FROM scoped_batches sb
			JOIN group_account_transfer_items gai ON gai.batch_id = sb.id
			LEFT JOIN usage_logs ul
				ON ul.account_id = gai.account_id
			   AND ul.group_id = sb.target_group_id
			   AND ul.created_at >= sb.usage_start
			   AND ul.created_at < sb.usage_end
		),
		daily_transfers AS (
			SELECT
				COUNT(*) AS transfer_count,
				COALESCE(SUM(account_count), 0) AS transferred_account_count
			FROM group_account_transfer_batches b
			WHERE b.target_group_id = $1
			  AND b.started_at >= $2
			  AND b.started_at < $3
			  AND ($5::bigint IS NULL OR b.source_group_id = $5::bigint)
		)
		SELECT
			daily_usage.request_count,
			daily_usage.total_tokens,
			daily_usage.actual_cost,
			daily_transfers.transfer_count,
			daily_transfers.transferred_account_count
		FROM daily_usage, daily_transfers`,
		[]any{useGroupID, window.StartAt, window.EndAt, window.Now, sourceArg},
		&overview.Daily.RequestCount,
		&overview.Daily.TotalTokens,
		&overview.Daily.ActualCost,
		&overview.Daily.TransferCount,
		&overview.Daily.TransferredAccountCount,
	); err != nil {
		return nil, err
	}

	current, err := r.getCurrentOperationBatch(ctx, exec, useGroupID, window, sourceGroupID)
	if err != nil {
		return nil, err
	}
	overview.CurrentBatch = current
	sourceStats, err := r.listOperationSourceStats(ctx, exec, useGroupID, window)
	if err != nil {
		return nil, err
	}
	overview.SourceStats = sourceStats
	return overview, nil
}

func (r *groupAutoTransferRepository) getCurrentOperationBatch(ctx context.Context, exec sqlExecutor, useGroupID int64, window service.GroupAutoTransferOperationWindow, sourceGroupID *int64) (*service.GroupAutoTransferOperationBatchSummary, error) {
	sourceArg := groupAutoTransferSourceGroupArg(sourceGroupID)
	rows, err := exec.QueryContext(ctx, `
		WITH scoped_batches AS (
			SELECT
				b.id,
				b.source_group_id,
				COALESCE(sg.name, '') AS source_group_name,
				b.target_group_id,
				COALESCE(tg.name, '') AS target_group_name,
				b.started_at,
				b.ended_at,
				b.lifecycle_status,
				b.end_reason,
				b.account_count,
				GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (COALESCE(b.ended_at, $5::timestamptz) - b.started_at))))::bigint AS lifetime_seconds,
				GREATEST(b.started_at, $3::timestamptz) AS usage_start,
				LEAST(COALESCE(b.ended_at, $5::timestamptz), $4::timestamptz) AS usage_end
			FROM group_account_transfer_batches b
			LEFT JOIN groups sg ON sg.id = b.source_group_id
			LEFT JOIN groups tg ON tg.id = b.target_group_id
			WHERE b.target_group_id = $1 AND b.lifecycle_status = $2
			  AND ($6::bigint IS NULL OR b.source_group_id = $6::bigint)
			ORDER BY b.started_at DESC, b.id DESC
			LIMIT 1
		)
		SELECT
			sb.id,
			sb.source_group_id,
			sb.source_group_name,
			sb.target_group_id,
			sb.target_group_name,
			sb.started_at,
			sb.ended_at,
			sb.lifecycle_status,
			sb.end_reason,
			sb.account_count,
			sb.lifetime_seconds,
			COUNT(ul.id) AS request_count,
			COALESCE(SUM(ul.input_tokens + ul.output_tokens + ul.cache_creation_tokens + ul.cache_read_tokens), 0) AS total_tokens,
			COALESCE(SUM(COALESCE(ul.actual_cost, 0)), 0) AS actual_cost
		FROM scoped_batches sb
		LEFT JOIN group_account_transfer_items gai ON gai.batch_id = sb.id
		LEFT JOIN usage_logs ul
			ON ul.account_id = gai.account_id
		   AND ul.group_id = sb.target_group_id
		   AND ul.created_at >= sb.usage_start
		   AND ul.created_at < sb.usage_end
		GROUP BY
			sb.id, sb.source_group_id, sb.source_group_name, sb.target_group_id,
			sb.target_group_name, sb.started_at, sb.ended_at, sb.lifecycle_status,
			sb.end_reason, sb.account_count, sb.lifetime_seconds`,
		useGroupID,
		service.GroupAutoTransferBatchLifecycleActive,
		window.StartAt,
		window.EndAt,
		window.Now,
		sourceArg,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	items, err := scanGroupAutoTransferOperationBatchSummaries(rows)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, nil
	}
	return &items[0], nil
}

func (r *groupAutoTransferRepository) listOperationSourceStats(ctx context.Context, exec sqlExecutor, useGroupID int64, window service.GroupAutoTransferOperationWindow) ([]service.GroupAutoTransferOperationSourceStats, error) {
	rows, err := exec.QueryContext(ctx, `
		WITH scoped_batches AS (
			SELECT
				b.id,
				b.source_group_id,
				COALESCE(sg.name, '') AS source_group_name,
				b.target_group_id,
				b.lifecycle_status,
				b.end_reason,
				b.account_count,
				GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (COALESCE(b.ended_at, $4::timestamptz) - b.started_at))))::bigint AS lifetime_seconds,
				GREATEST(b.started_at, $2::timestamptz) AS usage_start,
				LEAST(COALESCE(b.ended_at, $4::timestamptz), $3::timestamptz) AS usage_end
			FROM group_account_transfer_batches b
			LEFT JOIN groups sg ON sg.id = b.source_group_id
			WHERE b.target_group_id = $1
			  AND b.started_at < $3
			  AND COALESCE(b.ended_at, $4::timestamptz) > $2
		),
		batch_usage AS (
			SELECT
				sb.id,
				sb.source_group_id,
				sb.source_group_name,
				sb.lifecycle_status,
				sb.end_reason,
				sb.account_count,
				sb.lifetime_seconds,
				COUNT(ul.id) AS request_count,
				COALESCE(SUM(ul.input_tokens + ul.output_tokens + ul.cache_creation_tokens + ul.cache_read_tokens), 0) AS total_tokens,
				COALESCE(SUM(COALESCE(ul.actual_cost, 0)), 0) AS actual_cost
			FROM scoped_batches sb
			LEFT JOIN group_account_transfer_items gai ON gai.batch_id = sb.id
			LEFT JOIN usage_logs ul
				ON ul.account_id = gai.account_id
			   AND ul.group_id = sb.target_group_id
			   AND ul.created_at >= sb.usage_start
			   AND ul.created_at < sb.usage_end
			GROUP BY
				sb.id, sb.source_group_id, sb.source_group_name, sb.lifecycle_status,
				sb.end_reason, sb.account_count, sb.lifetime_seconds
		),
		reason_counts AS (
			SELECT
				source_group_id,
				end_reason AS reason,
				COUNT(*) AS count
			FROM batch_usage
			WHERE end_reason IS NOT NULL AND end_reason <> ''
			GROUP BY source_group_id, end_reason
		),
		source_stats AS (
			SELECT
				bu.source_group_id,
				MAX(bu.source_group_name) AS source_group_name,
				COUNT(*) AS batch_count,
				COALESCE(SUM(bu.account_count), 0) AS transferred_account_count,
				COALESCE(SUM(bu.request_count), 0) AS request_count,
				COALESCE(SUM(bu.total_tokens), 0) AS total_tokens,
				COALESCE(SUM(bu.actual_cost), 0) AS actual_cost,
				COALESCE(AVG(bu.account_count)::double precision, 0) AS avg_accounts_per_batch,
				COALESCE(AVG(bu.lifetime_seconds)::double precision, 0) AS avg_lifetime_seconds,
				COALESCE(MIN(bu.lifetime_seconds), 0) AS min_lifetime_seconds,
				COALESCE(MAX(bu.lifetime_seconds), 0) AS max_lifetime_seconds,
				COALESCE(SUM(CASE WHEN bu.lifecycle_status = 'active' THEN 1 ELSE 0 END), 0) AS active_batch_count,
				COALESCE(SUM(bu.request_count)::double precision / NULLIF(SUM(bu.account_count), 0), 0) AS avg_requests_per_account,
				COALESCE(SUM(bu.total_tokens)::double precision / NULLIF(SUM(bu.account_count), 0), 0) AS avg_tokens_per_account,
				COALESCE(SUM(bu.actual_cost)::double precision / NULLIF(SUM(bu.account_count), 0), 0) AS avg_cost_per_account,
				COALESCE((
					SELECT json_agg(
						json_build_object('reason', rc.reason, 'count', rc.count)
						ORDER BY rc.count DESC, rc.reason
					)
					FROM reason_counts rc
					WHERE rc.source_group_id = bu.source_group_id
				), '[]'::json) AS end_reasons
			FROM batch_usage bu
			GROUP BY bu.source_group_id
			ORDER BY actual_cost DESC, request_count DESC, bu.source_group_id
		)
		SELECT
			source_group_id,
			source_group_name,
			batch_count,
			transferred_account_count,
			request_count,
			total_tokens,
			actual_cost,
			avg_accounts_per_batch,
			avg_lifetime_seconds,
			min_lifetime_seconds,
			max_lifetime_seconds,
			active_batch_count,
			avg_requests_per_account,
			avg_tokens_per_account,
			avg_cost_per_account,
			end_reasons
		FROM source_stats`,
		useGroupID,
		window.StartAt,
		window.EndAt,
		window.Now,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	return scanGroupAutoTransferOperationSourceStats(rows)
}

func (r *groupAutoTransferRepository) ListOperationBatches(ctx context.Context, useGroupID int64, window service.GroupAutoTransferOperationWindow, sourceGroupID *int64, page, pageSize int) ([]service.GroupAutoTransferOperationBatchSummary, int64, error) {
	exec, err := r.executor()
	if err != nil {
		return nil, 0, err
	}
	page, pageSize = normalizeGroupAutoTransferOperationPagination(page, pageSize)
	sourceArg := groupAutoTransferSourceGroupArg(sourceGroupID)
	var total int64
	if err := scanSingleRow(ctx, exec, `
		SELECT COUNT(*)
		FROM group_account_transfer_batches b
		WHERE b.target_group_id = $1
		  AND b.started_at < $3
		  AND COALESCE(b.ended_at, $4::timestamptz) > $2
		  AND ($5::bigint IS NULL OR b.source_group_id = $5::bigint)`,
		[]any{useGroupID, window.StartAt, window.EndAt, window.Now, sourceArg}, &total); err != nil {
		return nil, 0, err
	}
	offset := (page - 1) * pageSize
	rows, err := exec.QueryContext(ctx, `
		WITH scoped_batches AS (
			SELECT
				b.id,
				b.source_group_id,
				COALESCE(sg.name, '') AS source_group_name,
				b.target_group_id,
				COALESCE(tg.name, '') AS target_group_name,
				b.started_at,
				b.ended_at,
				b.lifecycle_status,
				b.end_reason,
				b.account_count,
				GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (COALESCE(b.ended_at, $4::timestamptz) - b.started_at))))::bigint AS lifetime_seconds,
				GREATEST(b.started_at, $2::timestamptz) AS usage_start,
				LEAST(COALESCE(b.ended_at, $4::timestamptz), $3::timestamptz) AS usage_end
			FROM group_account_transfer_batches b
			LEFT JOIN groups sg ON sg.id = b.source_group_id
			LEFT JOIN groups tg ON tg.id = b.target_group_id
			WHERE b.target_group_id = $1
			  AND b.started_at < $3
			  AND COALESCE(b.ended_at, $4::timestamptz) > $2
			  AND ($5::bigint IS NULL OR b.source_group_id = $5::bigint)
			ORDER BY b.started_at DESC, b.id DESC
			LIMIT $6 OFFSET $7
		)
		SELECT
			sb.id,
			sb.source_group_id,
			sb.source_group_name,
			sb.target_group_id,
			sb.target_group_name,
			sb.started_at,
			sb.ended_at,
			sb.lifecycle_status,
			sb.end_reason,
			sb.account_count,
			sb.lifetime_seconds,
			COUNT(ul.id) AS request_count,
			COALESCE(SUM(ul.input_tokens + ul.output_tokens + ul.cache_creation_tokens + ul.cache_read_tokens), 0) AS total_tokens,
			COALESCE(SUM(COALESCE(ul.actual_cost, 0)), 0) AS actual_cost
		FROM scoped_batches sb
		LEFT JOIN group_account_transfer_items gai ON gai.batch_id = sb.id
		LEFT JOIN usage_logs ul
			ON ul.account_id = gai.account_id
		   AND ul.group_id = sb.target_group_id
		   AND ul.created_at >= sb.usage_start
		   AND ul.created_at < sb.usage_end
		GROUP BY
			sb.id, sb.source_group_id, sb.source_group_name, sb.target_group_id,
			sb.target_group_name, sb.started_at, sb.ended_at, sb.lifecycle_status,
			sb.end_reason, sb.account_count, sb.lifetime_seconds
		ORDER BY sb.started_at DESC, sb.id DESC`,
		useGroupID, window.StartAt, window.EndAt, window.Now, sourceArg, pageSize, offset)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()
	items, err := scanGroupAutoTransferOperationBatchSummaries(rows)
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

func (r *groupAutoTransferRepository) GetOperationBatchDetail(ctx context.Context, useGroupID, batchID int64, window service.GroupAutoTransferOperationWindow) (*service.GroupAutoTransferOperationBatchDetail, error) {
	exec, err := r.executor()
	if err != nil {
		return nil, err
	}
	rows, err := exec.QueryContext(ctx, `
		WITH scoped_batches AS (
			SELECT
				b.id,
				b.source_group_id,
				COALESCE(sg.name, '') AS source_group_name,
				b.target_group_id,
				COALESCE(tg.name, '') AS target_group_name,
				b.started_at,
				b.ended_at,
				b.lifecycle_status,
				b.end_reason,
				b.account_count,
				GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (COALESCE(b.ended_at, $5::timestamptz) - b.started_at))))::bigint AS lifetime_seconds,
				GREATEST(b.started_at, $3::timestamptz) AS usage_start,
				LEAST(COALESCE(b.ended_at, $5::timestamptz), $4::timestamptz) AS usage_end
			FROM group_account_transfer_batches b
			LEFT JOIN groups sg ON sg.id = b.source_group_id
			LEFT JOIN groups tg ON tg.id = b.target_group_id
			WHERE b.target_group_id = $1 AND b.id = $2
		)
		SELECT
			sb.id,
			sb.source_group_id,
			sb.source_group_name,
			sb.target_group_id,
			sb.target_group_name,
			sb.started_at,
			sb.ended_at,
			sb.lifecycle_status,
			sb.end_reason,
			sb.account_count,
			sb.lifetime_seconds,
			COUNT(ul.id) AS request_count,
			COALESCE(SUM(ul.input_tokens + ul.output_tokens + ul.cache_creation_tokens + ul.cache_read_tokens), 0) AS total_tokens,
			COALESCE(SUM(COALESCE(ul.actual_cost, 0)), 0) AS actual_cost
		FROM scoped_batches sb
		LEFT JOIN group_account_transfer_items gai ON gai.batch_id = sb.id
		LEFT JOIN usage_logs ul
			ON ul.account_id = gai.account_id
		   AND ul.group_id = sb.target_group_id
		   AND ul.created_at >= sb.usage_start
		   AND ul.created_at < sb.usage_end
		GROUP BY
			sb.id, sb.source_group_id, sb.source_group_name, sb.target_group_id,
			sb.target_group_name, sb.started_at, sb.ended_at, sb.lifecycle_status,
			sb.end_reason, sb.account_count, sb.lifetime_seconds`,
		useGroupID, batchID, window.StartAt, window.EndAt, window.Now)
	if err != nil {
		return nil, err
	}
	summaries, err := scanGroupAutoTransferOperationBatchSummaries(rows)
	if closeErr := rows.Close(); closeErr != nil && err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, err
	}
	if len(summaries) == 0 {
		return nil, service.ErrGroupAutoTransferBatchNotFound
	}

	accountRows, err := exec.QueryContext(ctx, `
		WITH batch_scope AS (
			SELECT
				b.id,
				b.source_group_id,
				b.target_group_id,
				b.started_at,
				GREATEST(b.started_at, $2::timestamptz) AS usage_start,
				LEAST(COALESCE(b.ended_at, $4::timestamptz), $3::timestamptz) AS usage_end
			FROM group_account_transfer_batches b
			WHERE b.id = $1
		)
		SELECT
			gai.account_id,
			COALESCE(a.name, '') AS account_name,
			COALESCE(a.source_group_id, bs.source_group_id) AS source_group_id,
			gai.source_priority,
			gai.target_priority,
			current_ag.group_id AS current_group_id,
			COALESCE(a.status, '') AS current_status,
			COALESCE(a.schedulable, FALSE) AS schedulable,
			COUNT(ul.id) AS request_count,
			COALESCE(SUM(ul.input_tokens + ul.output_tokens + ul.cache_creation_tokens + ul.cache_read_tokens), 0) AS total_tokens,
			COALESCE(SUM(COALESCE(ul.actual_cost, 0)), 0) AS actual_cost
		FROM group_account_transfer_items gai
		JOIN batch_scope bs ON bs.id = gai.batch_id
		JOIN accounts a ON a.id = gai.account_id
		LEFT JOIN LATERAL (
			SELECT ag.group_id
			FROM account_groups ag
			WHERE ag.account_id = gai.account_id
			ORDER BY ag.group_id
			LIMIT 1
		) current_ag ON TRUE
		LEFT JOIN usage_logs ul
			ON ul.account_id = gai.account_id
		   AND ul.group_id = bs.target_group_id
		   AND ul.created_at >= bs.usage_start
		   AND ul.created_at < bs.usage_end
		GROUP BY
			gai.account_id, a.name, a.source_group_id, bs.source_group_id,
			gai.source_priority, gai.target_priority, current_ag.group_id,
			a.status, a.schedulable
		ORDER BY gai.target_priority, gai.account_id`,
		batchID, window.StartAt, window.EndAt, window.Now)
	if err != nil {
		return nil, err
	}
	defer func() { _ = accountRows.Close() }()
	accounts := make([]service.GroupAutoTransferOperationBatchAccount, 0)
	for accountRows.Next() {
		var account service.GroupAutoTransferOperationBatchAccount
		var currentGroupID sql.NullInt64
		if err := accountRows.Scan(
			&account.AccountID,
			&account.AccountName,
			&account.SourceGroupID,
			&account.SourcePriority,
			&account.TargetPriority,
			&currentGroupID,
			&account.CurrentStatus,
			&account.Schedulable,
			&account.RequestCount,
			&account.TotalTokens,
			&account.ActualCost,
		); err != nil {
			return nil, err
		}
		account.CurrentGroupID = groupAutoTransferNullInt64Ptr(currentGroupID)
		accounts = append(accounts, account)
	}
	if err := accountRows.Err(); err != nil {
		return nil, err
	}
	return &service.GroupAutoTransferOperationBatchDetail{
		Batch:    summaries[0],
		Accounts: accounts,
		Window:   window,
	}, nil
}

func normalizeGroupAutoTransferOperationPagination(page, pageSize int) (int, int) {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	return page, pageSize
}

func groupAutoTransferSourceGroupArg(sourceGroupID *int64) any {
	if sourceGroupID == nil {
		return nil
	}
	return *sourceGroupID
}

func scanGroupAutoTransferOperationBatchSummaries(rows *sql.Rows) ([]service.GroupAutoTransferOperationBatchSummary, error) {
	items := make([]service.GroupAutoTransferOperationBatchSummary, 0)
	for rows.Next() {
		var item service.GroupAutoTransferOperationBatchSummary
		var endedAt sql.NullTime
		var endReason sql.NullString
		if err := rows.Scan(
			&item.ID,
			&item.SourceGroupID,
			&item.SourceGroupName,
			&item.TargetGroupID,
			&item.TargetGroupName,
			&item.StartedAt,
			&endedAt,
			&item.LifecycleStatus,
			&endReason,
			&item.AccountCount,
			&item.LifetimeSeconds,
			&item.RequestCount,
			&item.TotalTokens,
			&item.ActualCost,
		); err != nil {
			return nil, err
		}
		item.EndedAt = groupAutoTransferNullTimePtr(endedAt)
		item.EndReason = groupAutoTransferNullStringPtr(endReason)
		items = append(items, item)
	}
	return items, rows.Err()
}

func scanGroupAutoTransferOperationSourceStats(rows *sql.Rows) ([]service.GroupAutoTransferOperationSourceStats, error) {
	items := make([]service.GroupAutoTransferOperationSourceStats, 0)
	for rows.Next() {
		var item service.GroupAutoTransferOperationSourceStats
		var endReasons []byte
		if err := rows.Scan(
			&item.SourceGroupID,
			&item.SourceGroupName,
			&item.BatchCount,
			&item.TransferredAccountCount,
			&item.RequestCount,
			&item.TotalTokens,
			&item.ActualCost,
			&item.AvgAccountsPerBatch,
			&item.AvgLifetimeSeconds,
			&item.MinLifetimeSeconds,
			&item.MaxLifetimeSeconds,
			&item.ActiveBatchCount,
			&item.AvgRequestsPerAccount,
			&item.AvgTokensPerAccount,
			&item.AvgCostPerAccount,
			&endReasons,
		); err != nil {
			return nil, err
		}
		if len(endReasons) > 0 {
			if err := json.Unmarshal(endReasons, &item.EndReasons); err != nil {
				return nil, fmt.Errorf("scan group auto-transfer source stats end reasons: %w", err)
			}
		}
		if item.EndReasons == nil {
			item.EndReasons = []service.GroupAutoTransferOperationEndReasonCount{}
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func groupAutoTransferNullTimePtr(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	return &value.Time
}

func groupAutoTransferNullStringPtr(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	return &value.String
}

func groupAutoTransferNullInt64Ptr(value sql.NullInt64) *int64 {
	if !value.Valid {
		return nil
	}
	return &value.Int64
}

func (r *groupAutoTransferRepository) executor() (sqlExecutor, error) {
	if r == nil {
		return nil, errors.New("group auto-transfer repository is nil")
	}
	if r.sql != nil {
		return r.sql, nil
	}
	return nil, errors.New("group auto-transfer repository SQL executor is not configured")
}

func int64Ptr(value int64) *int64 {
	return &value
}
