package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

type RequestAuditUploadAllocator struct {
	audits   requestaudit.Repository
	groups   BaiduNetdiskModelGroupRepository
	accounts BaiduNetdiskAccountRepository
	uploads  BaiduNetdiskUploadRepository
}

func NewRequestAuditUploadAllocator(audits requestaudit.Repository, groups BaiduNetdiskModelGroupRepository, accounts BaiduNetdiskAccountRepository, uploads BaiduNetdiskUploadRepository) *RequestAuditUploadAllocator {
	return &RequestAuditUploadAllocator{audits: audits, groups: groups, accounts: accounts, uploads: uploads}
}

func (a *RequestAuditUploadAllocator) RunOnce(ctx context.Context, limit int) (int, error) {
	if a == nil || a.audits == nil || a.groups == nil || a.accounts == nil || a.uploads == nil {
		return 0, errors.New("upload allocator is unavailable")
	}
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	allocationStore, ok := a.uploads.(BaiduNetdiskUploadAllocationRepository)
	if !ok {
		return 0, errors.New("upload allocation repository is unavailable")
	}
	after, err := allocationStore.LoadAllocationCursor(ctx)
	if err != nil {
		return 0, err
	}
	maxID := int64(math.MaxInt64)
	files, err := a.audits.ListAfterID(ctx, requestaudit.FileFilter{}, after, maxID, limit)
	if err != nil {
		return 0, err
	}
	processed := 0
	for _, file := range files {
		modelGroup, err := a.groups.FindByModel(ctx, file.RequestedModel)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				return processed, err
			}
			_, err = allocationStore.AllocateAndAdvance(ctx, after, file, BaiduNetdiskUploadRoute{
				RoutingStatus: BaiduRoutingUnmatched,
				Status:        BaiduUploadItemPending,
			})
			if err != nil {
				return processed, err
			}
			after = file.ID
			processed++
			continue
		}
		account, err := a.accounts.Get(ctx, modelGroup.AccountID)
		if err != nil {
			return processed, err
		}
		status := BaiduUploadItemPending
		if !modelGroup.Enabled || !account.Enabled || account.Status != BaiduNetdiskStatusAuthorized {
			status = BaiduUploadItemPaused
		}
		_, err = allocationStore.AllocateAndAdvance(ctx, after, file, BaiduNetdiskUploadRoute{
			RoutingStatus: BaiduRoutingRouted,
			ModelGroupID:  modelGroup.ID,
			AccountID:     modelGroup.AccountID,
			RemoteDir:     modelGroup.RemoteDir,
			Status:        status,
		})
		if err != nil {
			return processed, err
		}
		after = file.ID
		processed++
	}
	return processed, nil
}

// RunRoundOnce scans only the immutable boundary captured by the round. The
// repository advances next_audit_file_id in the same transaction as the
// idempotent upload-item insert.
func (a *RequestAuditUploadAllocator) RunRoundOnce(ctx context.Context, round BaiduNetdiskUploadRound, limit int) (int, error) {
	if a == nil || a.audits == nil || a.groups == nil || a.accounts == nil || a.uploads == nil {
		return 0, errors.New("upload allocator is unavailable")
	}
	if round.ID <= 0 || round.NextAuditFileID < 0 || round.MaxAuditFileID < round.NextAuditFileID {
		return 0, errors.New("upload round boundary is invalid")
	}
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	allocationStore, ok := a.uploads.(BaiduNetdiskUploadRoundAllocationRepository)
	if !ok {
		return 0, errors.New("upload round allocation repository is unavailable")
	}
	files, err := a.audits.ListAfterID(ctx, requestaudit.FileFilter{}, round.NextAuditFileID, round.MaxAuditFileID, limit)
	if err != nil {
		return 0, err
	}
	after := round.NextAuditFileID
	processed := 0
	for _, file := range files {
		route, err := a.routeForFile(ctx, file)
		if err != nil {
			return processed, err
		}
		if _, err := allocationStore.AllocateAndAdvanceRound(ctx, round.ID, after, round.MaxAuditFileID, file, route); err != nil {
			return processed, err
		}
		after = file.ID
		processed++
	}
	return processed, nil
}

func (a *RequestAuditUploadAllocator) routeForFile(ctx context.Context, file requestaudit.FileIndex) (BaiduNetdiskUploadRoute, error) {
	modelGroup, err := a.groups.FindByModel(ctx, file.RequestedModel)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return BaiduNetdiskUploadRoute{RoutingStatus: BaiduRoutingUnmatched, Status: BaiduUploadItemPending}, nil
		}
		return BaiduNetdiskUploadRoute{}, err
	}
	account, err := a.accounts.Get(ctx, modelGroup.AccountID)
	if err != nil {
		return BaiduNetdiskUploadRoute{}, err
	}
	status := BaiduUploadItemPending
	if !modelGroup.Enabled || !account.Enabled || account.Status != BaiduNetdiskStatusAuthorized {
		status = BaiduUploadItemPaused
	}
	return BaiduNetdiskUploadRoute{
		RoutingStatus: BaiduRoutingRouted,
		ModelGroupID:  modelGroup.ID,
		AccountID:     modelGroup.AccountID,
		RemoteDir:     modelGroup.RemoteDir,
		Status:        status,
	}, nil
}

func (a *RequestAuditUploadAllocator) UnmatchedCounts(ctx context.Context) (map[string]int64, error) {
	if a == nil || a.uploads == nil {
		return nil, errors.New("upload allocator is unavailable")
	}
	allocationStore, ok := a.uploads.(BaiduNetdiskUploadAllocationRepository)
	if !ok {
		return nil, errors.New("upload allocation repository is unavailable")
	}
	countCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return allocationStore.CountUnmatchedByModel(countCtx)
}

func (a *RequestAuditUploadAllocator) RouteUnmatched(ctx context.Context, models []string, limit int) (BaiduNetdiskUploadRoutingResult, error) {
	if a == nil || a.groups == nil || a.accounts == nil || a.uploads == nil {
		return BaiduNetdiskUploadRoutingResult{}, errors.New("upload allocator is unavailable")
	}
	routingStore, ok := a.uploads.(BaiduNetdiskUploadUnmatchedRoutingRepository)
	if !ok {
		return BaiduNetdiskUploadRoutingResult{}, errors.New("upload unmatched routing repository is unavailable")
	}
	if limit <= 0 || limit > 1000 {
		limit = 100
	}

	normalizeModels := func(values []string) []string {
		modelSet := make(map[string]struct{}, len(values))
		for _, model := range values {
			if model = strings.TrimSpace(model); model != "" {
				modelSet[model] = struct{}{}
			}
		}
		result := make([]string, 0, len(modelSet))
		for model := range modelSet {
			result = append(result, model)
		}
		sort.Strings(result)
		return result
	}
	makeRoute := func(group BaiduNetdiskModelGroup, account BaiduNetdiskAccount) BaiduNetdiskUploadRoute {
		status := BaiduUploadItemPending
		if !group.Enabled || !account.Enabled || account.Status != BaiduNetdiskStatusAuthorized {
			status = BaiduUploadItemPaused
		}
		return BaiduNetdiskUploadRoute{
			RoutingStatus: BaiduRoutingRouted,
			ModelGroupID:  group.ID,
			AccountID:     group.AccountID,
			RemoteDir:     group.RemoteDir,
			Status:        status,
		}
	}

	normalizedModels := normalizeModels(models)
	routes := make(map[string]BaiduNetdiskUploadRoute, len(normalizedModels))
	if len(normalizedModels) == 0 {
		groups, err := a.groups.List(ctx)
		if err != nil {
			return BaiduNetdiskUploadRoutingResult{}, err
		}
		accounts, err := a.accounts.List(ctx)
		if err != nil {
			return BaiduNetdiskUploadRoutingResult{}, err
		}
		accountsByID := make(map[int64]BaiduNetdiskAccount, len(accounts))
		for _, account := range accounts {
			accountsByID[account.ID] = account
		}
		for _, group := range groups {
			groupModels := normalizeModels(group.Models)
			if len(groupModels) == 0 {
				continue
			}
			account, ok := accountsByID[group.AccountID]
			if !ok {
				return BaiduNetdiskUploadRoutingResult{}, fmt.Errorf("baidu netdisk account %d for model group %d is unavailable", group.AccountID, group.ID)
			}
			route := makeRoute(group, account)
			for _, model := range groupModels {
				routes[model] = route
			}
		}
	} else {
		accountCache := make(map[int64]BaiduNetdiskAccount)
		for _, model := range normalizedModels {
			group, err := a.groups.FindByModel(ctx, model)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					continue
				}
				return BaiduNetdiskUploadRoutingResult{}, err
			}
			account, ok := accountCache[group.AccountID]
			if !ok {
				account, err = a.accounts.Get(ctx, group.AccountID)
				if err != nil {
					return BaiduNetdiskUploadRoutingResult{}, err
				}
				accountCache[group.AccountID] = account
			}
			routes[model] = makeRoute(group, account)
		}
	}
	if len(routes) == 0 {
		return BaiduNetdiskUploadRoutingResult{}, nil
	}
	return routingStore.RouteUnmatched(ctx, routes, limit)
}
