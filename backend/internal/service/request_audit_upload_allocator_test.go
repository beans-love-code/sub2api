package service

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
)

var _ BaiduNetdiskUploadUnmatchedRoutingRepository = (*allocatorUploadRepository)(nil)
var _ BaiduNetdiskUploadRoundAllocationRepository = (*allocatorUploadRepository)(nil)
var _ BaiduNetdiskUploadUnmatchedRoutingRepository = (*allocatorUnmatchedRoutingUploadRepository)(nil)
var _ BaiduNetdiskUploadRepository = (*allocatorUnmatchedRoutingUploadRepository)(nil)

func TestRequestAuditUploadAllocatorPersistsSourceSnapshot(t *testing.T) {
	createdAt := time.Date(2026, 8, 16, 10, 30, 0, 0, time.UTC)
	audits := &allocatorAuditRepository{files: []requestaudit.FileIndex{{
		ID:             101,
		RequestID:      "req-source-101",
		RequestedModel: "gpt-5",
		FilePath:       "openai/gpt-5/2026-08-16/req-source-101.json",
		FileSize:       4096,
		SHA256:         "source-sha-101",
		CreatedAt:      createdAt,
	}}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, Enabled: true, RemoteDir: "gpt-5"}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}
	uploads := &allocatorUploadRepository{}
	allocator := NewRequestAuditUploadAllocator(audits, groups, accounts, uploads)

	processed, err := allocator.RunOnce(context.Background(), 10)
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if processed != 1 {
		t.Fatalf("RunOnce() processed = %d, want 1", processed)
	}
	item := uploads.lastItem
	if item.AuditFileID != 101 || item.SourceAuditFileID != 101 {
		t.Fatalf("source audit ids = (%d, %d), want (101, 101)", item.AuditFileID, item.SourceAuditFileID)
	}
	if item.SourceRequestID != "req-source-101" || item.SourcePath != "openai/gpt-5/2026-08-16/req-source-101.json" {
		t.Fatalf("source identity = (%q, %q)", item.SourceRequestID, item.SourcePath)
	}
	if item.SourceSize != 4096 || item.SourceSHA256 != "source-sha-101" {
		t.Fatalf("source integrity = (%d, %q)", item.SourceSize, item.SourceSHA256)
	}
	if item.SourceCreatedAt != createdAt {
		t.Fatalf("source created at = %v, want %v", item.SourceCreatedAt, createdAt)
	}
	if item.RoutingStatus != BaiduRoutingRouted {
		t.Fatalf("routing status = %q, want %q", item.RoutingStatus, BaiduRoutingRouted)
	}
	if item.CleanupStatus != BaiduCleanupWaiting {
		t.Fatalf("cleanup status = %q, want %q", item.CleanupStatus, BaiduCleanupWaiting)
	}
	if item.CleanupAttempts != 0 || item.CleanupLastError != "" || item.CleanupNextRetryAt != nil || item.CleanupLeaseOwner != "" || item.CleanupLeaseUntil != nil || item.CleanedAt != nil {
		t.Fatalf("new item must start with an empty cleanup retry ledger: %+v", item)
	}
}

func TestRequestAuditUploadAllocatorPersistsUnmatchedRouteBeforeAdvancingCursor(t *testing.T) {
	createdAt := time.Date(2026, 8, 17, 8, 0, 0, 0, time.UTC)
	audits := &allocatorAuditRepository{files: []requestaudit.FileIndex{{
		ID:             102,
		RequestID:      "req-unmatched-102",
		RequestedModel: "future-model",
		FilePath:       "openai/future-model/req-unmatched-102.json",
		FileSize:       512,
		SHA256:         "source-sha-102",
		CreatedAt:      createdAt,
	}}}
	groups := &allocatorModelGroupRepository{findErr: sql.ErrNoRows}
	uploads := &allocatorUploadRepository{}
	allocator := NewRequestAuditUploadAllocator(audits, groups, &fakePackagerAccountRepository{}, uploads)

	processed, err := allocator.RunOnce(context.Background(), 10)
	if err != nil {
		t.Fatalf("RunOnce() error = %v", err)
	}
	if processed != 1 || uploads.cursor != 102 {
		t.Fatalf("RunOnce() processed=%d cursor=%d, want 1 and 102", processed, uploads.cursor)
	}
	item := uploads.lastItem
	if item.RoutingStatus != BaiduRoutingUnmatched || item.Status != BaiduUploadItemPending {
		t.Fatalf("unmatched route = (%q, %q), want (%q, %q)", item.RoutingStatus, item.Status, BaiduRoutingUnmatched, BaiduUploadItemPending)
	}
	if item.ModelGroupID != 0 || item.AccountID != 0 || item.RemoteDir != "" {
		t.Fatalf("unmatched route must not bind a target: %+v", item)
	}
	counts, err := allocator.UnmatchedCounts(context.Background())
	if err != nil {
		t.Fatalf("UnmatchedCounts() error = %v", err)
	}
	if counts["future-model"] != 1 {
		t.Fatalf("persistent unmatched counts = %#v, want future-model=1", counts)
	}
}

func TestRequestAuditUploadAllocatorRoundHonorsSnapshotBoundary(t *testing.T) {
	audits := &allocatorAuditRepository{files: []requestaudit.FileIndex{
		{ID: 11, RequestedModel: "gpt-5", RequestID: "req-11"},
		{ID: 12, RequestedModel: "gpt-5", RequestID: "req-12"},
		{ID: 13, RequestedModel: "gpt-5", RequestID: "req-13"},
	}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, Enabled: true, RemoteDir: "gpt-5"}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}
	uploads := &allocatorUploadRepository{roundCursor: 10}
	allocator := NewRequestAuditUploadAllocator(audits, groups, accounts, uploads)
	round := BaiduNetdiskUploadRound{ID: 7, NextAuditFileID: 10, MaxAuditFileID: 12, Status: BaiduUploadRoundScanning}

	processed, err := allocator.RunRoundOnce(context.Background(), round, 100)
	if err != nil {
		t.Fatalf("RunRoundOnce() error = %v", err)
	}
	if processed != 2 {
		t.Fatalf("RunRoundOnce() processed = %d, want 2", processed)
	}
	if got := uploads.roundAllocatedSnapshot(); !reflect.DeepEqual(got, []int64{11, 12}) {
		t.Fatalf("round allocated ids = %#v, want [11 12]", got)
	}
	if uploads.roundCursor != 12 {
		t.Fatalf("round cursor = %d, want 12", uploads.roundCursor)
	}
}

func TestRequestAuditUploadAllocatorUnmatchedCountsReturnsRepositoryError(t *testing.T) {
	countErr := errors.New("count unmatched models")
	allocator := NewRequestAuditUploadAllocator(nil, nil, nil, &allocatorUploadRepository{countErr: countErr})

	counts, err := allocator.UnmatchedCounts(context.Background())
	if counts != nil {
		t.Fatalf("UnmatchedCounts() counts = %#v, want nil", counts)
	}
	if !errors.Is(err, countErr) {
		t.Fatalf("UnmatchedCounts() error = %v, want %v", err, countErr)
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedNormalizesSpecifiedModels(t *testing.T) {
	groups := &allocatorRoutingGroupRepository{groups: map[string]BaiduNetdiskModelGroup{
		"alpha": {ID: 11, AccountID: 101, Enabled: true, RemoteDir: "alpha-dir"},
		"beta":  {ID: 12, AccountID: 102, Enabled: true, RemoteDir: "beta-dir"},
	}}
	accounts := &allocatorRoutingAccountRepository{accounts: map[int64]BaiduNetdiskAccount{
		101: {ID: 101, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
		102: {ID: 102, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
	}}
	uploads := &allocatorUploadRepository{routeResult: BaiduNetdiskUploadRoutingResult{Routed: 2}}
	allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)

	result, err := allocator.RouteUnmatched(context.Background(), []string{" beta ", "alpha", "", "alpha", " beta"}, 7)
	if err != nil {
		t.Fatalf("RouteUnmatched() error = %v", err)
	}
	if result != (BaiduNetdiskUploadRoutingResult{Routed: 2}) {
		t.Fatalf("RouteUnmatched() result = %+v, want routed=2", result)
	}
	if calls, _ := groups.callSnapshot(); !reflect.DeepEqual(calls, []string{"alpha", "beta"}) {
		t.Fatalf("FindByModel() calls = %#v, want sorted unique models", calls)
	}
	routes, routeLimit, _ := uploads.routingSnapshot()
	if routeLimit != 7 {
		t.Fatalf("RouteUnmatched() repository limit = %d, want 7", routeLimit)
	}
	for model, want := range map[string]BaiduNetdiskUploadRoute{
		"alpha": {RoutingStatus: BaiduRoutingRouted, ModelGroupID: 11, AccountID: 101, RemoteDir: "alpha-dir", Status: BaiduUploadItemPending},
		"beta":  {RoutingStatus: BaiduRoutingRouted, ModelGroupID: 12, AccountID: 102, RemoteDir: "beta-dir", Status: BaiduUploadItemPending},
	} {
		if got := routes[model]; got != want {
			t.Fatalf("route[%q] = %+v, want %+v", model, got, want)
		}
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedUsesConfiguredGroupsForEmptyFilter(t *testing.T) {
	groups := &allocatorRoutingGroupRepository{listed: []BaiduNetdiskModelGroup{
		{ID: 11, AccountID: 101, Enabled: true, RemoteDir: "active-dir", Models: []string{" beta ", "alpha", "alpha", ""}},
		{ID: 12, AccountID: 102, Enabled: false, RemoteDir: "paused-dir", Models: []string{"gamma"}},
	}}
	accounts := &allocatorRoutingAccountRepository{listed: []BaiduNetdiskAccount{
		{ID: 101, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
		{ID: 102, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
	}}
	uploads := &allocatorUploadRepository{countErr: errors.New("counts must not be queried"), routeResult: BaiduNetdiskUploadRoutingResult{Routed: 2, Paused: 1}}
	allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)

	result, err := allocator.RouteUnmatched(context.Background(), nil, 10)
	if err != nil {
		t.Fatalf("RouteUnmatched() error = %v", err)
	}
	if result != (BaiduNetdiskUploadRoutingResult{Routed: 2, Paused: 1}) {
		t.Fatalf("RouteUnmatched() result = %+v, want routed=2 paused=1", result)
	}
	findCalls, listCalls := groups.callSnapshot()
	if len(findCalls) != 0 || listCalls != 1 {
		t.Fatalf("group calls = find:%#v list:%d, want only one List", findCalls, listCalls)
	}
	getCalls, accountListCalls := accounts.callSnapshot()
	if len(getCalls) != 0 || accountListCalls != 1 {
		t.Fatalf("account calls = get:%#v list:%d, want only one List", getCalls, accountListCalls)
	}
	if calls := uploads.countCallSnapshot(); calls != 0 {
		t.Fatalf("CountUnmatchedByModel() calls = %d, want 0", calls)
	}
	routes, _, _ := uploads.routingSnapshot()
	for model, want := range map[string]BaiduNetdiskUploadRoute{
		"alpha": {RoutingStatus: BaiduRoutingRouted, ModelGroupID: 11, AccountID: 101, RemoteDir: "active-dir", Status: BaiduUploadItemPending},
		"beta":  {RoutingStatus: BaiduRoutingRouted, ModelGroupID: 11, AccountID: 101, RemoteDir: "active-dir", Status: BaiduUploadItemPending},
		"gamma": {RoutingStatus: BaiduRoutingRouted, ModelGroupID: 12, AccountID: 102, RemoteDir: "paused-dir", Status: BaiduUploadItemPaused},
	} {
		if got := routes[model]; got != want {
			t.Fatalf("route[%q] = %+v, want %+v", model, got, want)
		}
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedEmptyFilterReturnsZeroWithoutConfiguredRoutes(t *testing.T) {
	groups := &allocatorRoutingGroupRepository{}
	accounts := &allocatorRoutingAccountRepository{}
	uploads := &allocatorUploadRepository{}
	allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)

	result, err := allocator.RouteUnmatched(context.Background(), nil, 10)
	if err != nil {
		t.Fatalf("RouteUnmatched() error = %v", err)
	}
	_, groupListCalls := groups.callSnapshot()
	_, accountListCalls := accounts.callSnapshot()
	_, _, routeCalls := uploads.routingSnapshot()
	if result != (BaiduNetdiskUploadRoutingResult{}) || groupListCalls != 1 || accountListCalls != 1 || routeCalls != 0 {
		t.Fatalf("RouteUnmatched() result=%+v group lists=%d account lists=%d route calls=%d, want zero after one bulk read each", result, groupListCalls, accountListCalls, routeCalls)
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedPausesUnavailableTargets(t *testing.T) {
	groups := &allocatorRoutingGroupRepository{groups: map[string]BaiduNetdiskModelGroup{
		"account-disabled":     {ID: 11, AccountID: 101, Enabled: true},
		"group-disabled":       {ID: 12, AccountID: 102, Enabled: false},
		"account-unauthorized": {ID: 13, AccountID: 103, Enabled: true},
	}}
	accounts := &allocatorRoutingAccountRepository{accounts: map[int64]BaiduNetdiskAccount{
		101: {ID: 101, Enabled: false, Status: BaiduNetdiskStatusAuthorized},
		102: {ID: 102, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
		103: {ID: 103, Enabled: true, Status: BaiduNetdiskStatusUnauthorized},
	}}
	uploads := &allocatorUploadRepository{routeResult: BaiduNetdiskUploadRoutingResult{Paused: 3}}
	allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)

	result, err := allocator.RouteUnmatched(context.Background(), []string{"group-disabled", "account-disabled", "account-unauthorized"}, 10)
	if err != nil {
		t.Fatalf("RouteUnmatched() error = %v", err)
	}
	if result.Paused != 3 {
		t.Fatalf("RouteUnmatched() result = %+v, want paused=3", result)
	}
	routes, _, _ := uploads.routingSnapshot()
	for model, route := range routes {
		if route.Status != BaiduUploadItemPaused {
			t.Fatalf("route[%q].Status = %q, want paused", model, route.Status)
		}
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedSkipsMissingModels(t *testing.T) {
	groups := &allocatorRoutingGroupRepository{
		groups: map[string]BaiduNetdiskModelGroup{
			"active": {ID: 11, AccountID: 101, Enabled: true},
		},
		errs: map[string]error{"missing": sql.ErrNoRows},
	}
	accounts := &allocatorRoutingAccountRepository{accounts: map[int64]BaiduNetdiskAccount{
		101: {ID: 101, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
	}}
	uploads := &allocatorUploadRepository{routeResult: BaiduNetdiskUploadRoutingResult{Routed: 1}}
	allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)

	result, err := allocator.RouteUnmatched(context.Background(), []string{"missing", "active"}, 10)
	if err != nil {
		t.Fatalf("RouteUnmatched() error = %v", err)
	}
	routes, _, _ := uploads.routingSnapshot()
	if result.Routed != 1 || len(routes) != 1 {
		t.Fatalf("RouteUnmatched() result=%+v routes=%#v, want only active model", result, routes)
	}
	if _, ok := routes["missing"]; ok {
		t.Fatal("missing model was sent to routing repository")
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedCachesAccountsForSpecifiedModels(t *testing.T) {
	groups := &allocatorRoutingGroupRepository{groups: map[string]BaiduNetdiskModelGroup{
		"alpha": {ID: 11, AccountID: 101, Enabled: true},
		"beta":  {ID: 12, AccountID: 101, Enabled: true},
	}}
	accounts := &allocatorRoutingAccountRepository{accounts: map[int64]BaiduNetdiskAccount{
		101: {ID: 101, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
	}}
	uploads := &allocatorUploadRepository{}
	allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)

	_, err := allocator.RouteUnmatched(context.Background(), []string{"beta", "alpha"}, 10)
	if err != nil {
		t.Fatalf("RouteUnmatched() error = %v", err)
	}
	getCalls, listCalls := accounts.callSnapshot()
	if !reflect.DeepEqual(getCalls, []int64{101}) || listCalls != 0 {
		t.Fatalf("account calls = get:%#v list:%d, want one cached Get", getCalls, listCalls)
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedEmptyFilterRequiresConfiguredAccount(t *testing.T) {
	groups := &allocatorRoutingGroupRepository{listed: []BaiduNetdiskModelGroup{
		{ID: 11, AccountID: 999, Enabled: true, Models: []string{"alpha"}},
	}}
	accounts := &allocatorRoutingAccountRepository{}
	allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, &allocatorUploadRepository{})

	_, err := allocator.RouteUnmatched(context.Background(), nil, 10)
	if err == nil || !strings.Contains(err.Error(), "account 999") {
		t.Fatalf("RouteUnmatched() error = %v, want explicit missing account error", err)
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedReturnsZeroWhenNoModelCanRoute(t *testing.T) {
	groups := &allocatorRoutingGroupRepository{errs: map[string]error{"missing": sql.ErrNoRows}}
	uploads := &allocatorUploadRepository{}
	allocator := NewRequestAuditUploadAllocator(nil, groups, &allocatorRoutingAccountRepository{}, uploads)

	result, err := allocator.RouteUnmatched(context.Background(), []string{"missing"}, 10)
	if err != nil {
		t.Fatalf("RouteUnmatched() error = %v", err)
	}
	_, _, calls := uploads.routingSnapshot()
	if result != (BaiduNetdiskUploadRoutingResult{}) || calls != 0 {
		t.Fatalf("RouteUnmatched() result=%+v repository calls=%d, want zero without repository call", result, calls)
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedReturnsDependencyErrors(t *testing.T) {
	t.Run("model group list", func(t *testing.T) {
		wantErr := errors.New("list model groups")
		allocator := NewRequestAuditUploadAllocator(nil, &allocatorRoutingGroupRepository{listErr: wantErr}, &allocatorRoutingAccountRepository{}, &allocatorUploadRepository{})
		_, err := allocator.RouteUnmatched(context.Background(), nil, 10)
		if !errors.Is(err, wantErr) {
			t.Fatalf("RouteUnmatched() error = %v, want %v", err, wantErr)
		}
	})

	t.Run("account list", func(t *testing.T) {
		wantErr := errors.New("list accounts")
		allocator := NewRequestAuditUploadAllocator(nil, &allocatorRoutingGroupRepository{}, &allocatorRoutingAccountRepository{listErr: wantErr}, &allocatorUploadRepository{})
		_, err := allocator.RouteUnmatched(context.Background(), nil, 10)
		if !errors.Is(err, wantErr) {
			t.Fatalf("RouteUnmatched() error = %v, want %v", err, wantErr)
		}
	})

	t.Run("model group", func(t *testing.T) {
		wantErr := errors.New("find model group")
		groups := &allocatorRoutingGroupRepository{errs: map[string]error{"alpha": wantErr}}
		uploads := &allocatorUploadRepository{}
		allocator := NewRequestAuditUploadAllocator(nil, groups, &allocatorRoutingAccountRepository{}, uploads)
		_, err := allocator.RouteUnmatched(context.Background(), []string{"alpha"}, 10)
		_, _, calls := uploads.routingSnapshot()
		if !errors.Is(err, wantErr) || calls != 0 {
			t.Fatalf("RouteUnmatched() error=%v calls=%d, want group error before repository", err, calls)
		}
	})

	t.Run("account", func(t *testing.T) {
		wantErr := errors.New("load account")
		groups := &allocatorRoutingGroupRepository{groups: map[string]BaiduNetdiskModelGroup{"alpha": {ID: 11, AccountID: 101, Enabled: true}}}
		accounts := &allocatorRoutingAccountRepository{errs: map[int64]error{101: wantErr}}
		uploads := &allocatorUploadRepository{}
		allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)
		_, err := allocator.RouteUnmatched(context.Background(), []string{"alpha"}, 10)
		_, _, calls := uploads.routingSnapshot()
		if !errors.Is(err, wantErr) || calls != 0 {
			t.Fatalf("RouteUnmatched() error=%v calls=%d, want account error before repository", err, calls)
		}
	})

	t.Run("routing repository", func(t *testing.T) {
		wantErr := errors.New("route unmatched")
		groups := &allocatorRoutingGroupRepository{groups: map[string]BaiduNetdiskModelGroup{"alpha": {ID: 11, AccountID: 101, Enabled: true}}}
		accounts := &allocatorRoutingAccountRepository{accounts: map[int64]BaiduNetdiskAccount{101: {ID: 101, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}}
		uploads := &allocatorUploadRepository{routeErr: wantErr}
		allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)
		_, err := allocator.RouteUnmatched(context.Background(), []string{"alpha"}, 10)
		if !errors.Is(err, wantErr) {
			t.Fatalf("RouteUnmatched() error = %v, want %v", err, wantErr)
		}
	})
}

func TestRequestAuditUploadAllocatorRouteUnmatchedRequiresRoutingRepository(t *testing.T) {
	allocator := NewRequestAuditUploadAllocator(nil, &allocatorRoutingGroupRepository{}, &allocatorRoutingAccountRepository{}, &allocatorUnsupportedRoutingRepository{})

	_, err := allocator.RouteUnmatched(context.Background(), []string{"alpha"}, 10)
	if err == nil || err.Error() != "upload unmatched routing repository is unavailable" {
		t.Fatalf("RouteUnmatched() error = %v, want explicit unsupported repository error", err)
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedExplicitModelsOnlyRequireRoutingRepository(t *testing.T) {
	groups := &allocatorRoutingGroupRepository{groups: map[string]BaiduNetdiskModelGroup{
		"alpha": {ID: 11, AccountID: 101, Enabled: true},
	}}
	accounts := &allocatorRoutingAccountRepository{accounts: map[int64]BaiduNetdiskAccount{
		101: {ID: 101, Enabled: true, Status: BaiduNetdiskStatusAuthorized},
	}}
	uploads := &allocatorUnmatchedRoutingUploadRepository{result: BaiduNetdiskUploadRoutingResult{Routed: 1}}
	allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)

	result, err := allocator.RouteUnmatched(context.Background(), []string{"alpha"}, 10)
	if err != nil {
		t.Fatalf("RouteUnmatched() error = %v", err)
	}
	if result.Routed != 1 || uploads.callSnapshot() != 1 {
		t.Fatalf("RouteUnmatched() result=%+v calls=%d, want routing-only repository success", result, uploads.callSnapshot())
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedPassesRequestContext(t *testing.T) {
	type contextKey string
	const key contextKey = "routing-request"
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), key, "request-42"))
	cancel()
	groups := &allocatorRoutingGroupRepository{
		contextKey: key,
		groups:     map[string]BaiduNetdiskModelGroup{"alpha": {ID: 11, AccountID: 101, Enabled: true}},
	}
	accounts := &allocatorRoutingAccountRepository{
		contextKey: key,
		accounts:   map[int64]BaiduNetdiskAccount{101: {ID: 101, Enabled: true, Status: BaiduNetdiskStatusAuthorized}},
	}
	uploads := &allocatorUploadRepository{contextKey: key}
	allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)

	_, err := allocator.RouteUnmatched(ctx, []string{"alpha"}, 10)
	if err != nil {
		t.Fatalf("RouteUnmatched() error = %v", err)
	}
	for dependency, observation := range map[string]allocatorContextObservation{
		"group":   groups.contextSnapshot(),
		"account": accounts.contextSnapshot(),
		"routing": uploads.contextSnapshot(),
	} {
		if observation.value != "request-42" || !errors.Is(observation.err, context.Canceled) {
			t.Fatalf("%s context = (%v, %v), want request value and cancellation", dependency, observation.value, observation.err)
		}
	}
}

func TestRequestAuditUploadAllocatorRouteUnmatchedNormalizesLimit(t *testing.T) {
	for _, test := range []struct {
		name  string
		limit int
		want  int
	}{
		{name: "zero", limit: 0, want: 100},
		{name: "negative", limit: -1, want: 100},
		{name: "over maximum", limit: 1001, want: 100},
		{name: "maximum", limit: 1000, want: 1000},
	} {
		t.Run(test.name, func(t *testing.T) {
			groups := &allocatorRoutingGroupRepository{groups: map[string]BaiduNetdiskModelGroup{"alpha": {ID: 11, AccountID: 101, Enabled: true}}}
			accounts := &allocatorRoutingAccountRepository{accounts: map[int64]BaiduNetdiskAccount{101: {ID: 101, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}}
			uploads := &allocatorUploadRepository{}
			allocator := NewRequestAuditUploadAllocator(nil, groups, accounts, uploads)

			_, err := allocator.RouteUnmatched(context.Background(), []string{"alpha"}, test.limit)
			if err != nil {
				t.Fatalf("RouteUnmatched() error = %v", err)
			}
			_, routeLimit, _ := uploads.routingSnapshot()
			if routeLimit != test.want {
				t.Fatalf("repository limit = %d, want %d", routeLimit, test.want)
			}
		})
	}
}

func TestRequestAuditUploadAllocatorAdvancesCursorOnlyAfterItemIsPersisted(t *testing.T) {
	audits := &allocatorAuditRepository{files: []requestaudit.FileIndex{{ID: 1, RequestedModel: "gpt-5", FilePath: "records/1.json"}}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, Enabled: true, RemoteDir: "gpt-5"}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, Enabled: true, Status: BaiduNetdiskStatusAuthorized, RemoteRoot: "/apps/sub2api"}}
	uploads := &allocatorUploadRepository{allocateErr: errors.New("temporary database error")}
	allocator := NewRequestAuditUploadAllocator(audits, groups, accounts, uploads)

	processed, err := allocator.RunOnce(context.Background(), 10)
	if err == nil {
		t.Fatal("RunOnce() succeeded while upload item persistence failed")
	}
	if processed != 0 || uploads.cursor != 0 {
		t.Fatalf("failed run processed=%d cursor=%d, want 0 and 0", processed, uploads.cursor)
	}

	uploads.allocateErr = nil
	processed, err = allocator.RunOnce(context.Background(), 10)
	if err != nil {
		t.Fatalf("RunOnce() retry error = %v", err)
	}
	if processed != 1 || uploads.cursor != 1 {
		t.Fatalf("retry processed=%d cursor=%d, want 1 and 1", processed, uploads.cursor)
	}
	if uploads.allocateCalls != 2 {
		t.Fatalf("AllocateAndAdvance() calls = %d, want 2", uploads.allocateCalls)
	}
}

func TestRequestAuditUploadAllocatorReturnsRecognizableConcurrentCursorConflict(t *testing.T) {
	audits := &allocatorAuditRepository{files: []requestaudit.FileIndex{{ID: 1, RequestedModel: "gpt-5"}}}
	groups := &fakePackagerModelGroupRepository{group: BaiduNetdiskModelGroup{ID: 2, AccountID: 9, Enabled: true}}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, Enabled: true, Status: BaiduNetdiskStatusAuthorized}}
	uploads := &allocatorUploadRepository{conflictOnAllocate: true}
	allocator := NewRequestAuditUploadAllocator(audits, groups, accounts, uploads)

	processed, err := allocator.RunOnce(context.Background(), 10)
	if processed != 0 {
		t.Fatalf("RunOnce() processed = %d, want 0", processed)
	}
	if !errors.Is(err, ErrRequestAuditUploadAllocationCursorConflict) {
		t.Fatalf("RunOnce() error = %v, want cursor conflict", err)
	}
	if uploads.cursor != 1 {
		t.Fatalf("winning concurrent cursor = %d, want 1", uploads.cursor)
	}
}

type allocatorAuditRepository struct {
	fakePackagerAuditRepository
	files []requestaudit.FileIndex
}

func (r *allocatorAuditRepository) ListAfterID(_ context.Context, _ requestaudit.FileFilter, afterID, maxID int64, limit int) ([]requestaudit.FileIndex, error) {
	result := make([]requestaudit.FileIndex, 0, limit)
	for _, file := range r.files {
		if file.ID > afterID && file.ID <= maxID {
			result = append(result, file)
			if len(result) == limit {
				break
			}
		}
	}
	return result, nil
}

type allocatorUploadRepository struct {
	mu                 sync.Mutex
	cursor             int64
	allocateErr        error
	conflictOnAllocate bool
	allocateCalls      int
	lastItem           BaiduNetdiskUploadItem
	unmatched          map[string]int64
	countErr           error
	countCalls         int
	routes             map[string]BaiduNetdiskUploadRoute
	routeLimit         int
	routeCalls         int
	routeResult        BaiduNetdiskUploadRoutingResult
	routeErr           error
	contextKey         any
	contextObservation allocatorContextObservation
	roundCursor        int64
	roundAllocated     []int64
}

func (r *allocatorUploadRepository) LoadAllocationCursor(context.Context) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cursor, nil
}
func (r *allocatorUploadRepository) AllocateAndAdvance(_ context.Context, expected int64, file requestaudit.FileIndex, route BaiduNetdiskUploadRoute) (BaiduNetdiskUploadItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.allocateCalls++
	item := BaiduNetdiskUploadItem{
		AuditFileID:       file.ID,
		SourceAuditFileID: file.ID,
		SourceRequestID:   file.RequestID,
		ModelGroupID:      route.ModelGroupID,
		AccountID:         route.AccountID,
		ModelName:         file.RequestedModel,
		RemoteDir:         route.RemoteDir,
		SourcePath:        file.FilePath,
		SourceSize:        file.FileSize,
		SourceSHA256:      file.SHA256,
		SourceCreatedAt:   file.CreatedAt,
		RoutingStatus:     route.RoutingStatus,
		Status:            route.Status,
		CleanupStatus:     BaiduCleanupWaiting,
	}
	r.lastItem = item
	if r.allocateErr != nil {
		return BaiduNetdiskUploadItem{}, r.allocateErr
	}
	if r.conflictOnAllocate {
		r.cursor = file.ID
		return BaiduNetdiskUploadItem{}, ErrRequestAuditUploadAllocationCursorConflict
	}
	if r.cursor != expected || file.ID <= expected {
		return BaiduNetdiskUploadItem{}, ErrRequestAuditUploadAllocationCursorConflict
	}
	r.cursor = file.ID
	if route.RoutingStatus == BaiduRoutingUnmatched {
		if r.unmatched == nil {
			r.unmatched = make(map[string]int64)
		}
		r.unmatched[file.RequestedModel]++
	}
	item.ID = 1
	return item, nil
}
func (r *allocatorUploadRepository) AllocateAndAdvanceRound(_ context.Context, roundID, expected, maxID int64, file requestaudit.FileIndex, route BaiduNetdiskUploadRoute) (BaiduNetdiskUploadItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if roundID <= 0 || r.roundCursor != expected || file.ID <= expected || file.ID > maxID {
		return BaiduNetdiskUploadItem{}, ErrRequestAuditUploadAllocationCursorConflict
	}
	r.roundCursor = file.ID
	r.roundAllocated = append(r.roundAllocated, file.ID)
	return BaiduNetdiskUploadItem{ID: int64(len(r.roundAllocated)), RoundID: roundID, AuditFileID: file.ID, SourceAuditFileID: file.ID, ModelName: file.RequestedModel, RoutingStatus: route.RoutingStatus, Status: route.Status}, nil
}

func (r *allocatorUploadRepository) roundAllocatedSnapshot() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64(nil), r.roundAllocated...)
}
func (r *allocatorUploadRepository) CountUnmatchedByModel(context.Context) (map[string]int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.countCalls++
	if r.countErr != nil {
		return nil, r.countErr
	}
	result := make(map[string]int64, len(r.unmatched))
	for model, count := range r.unmatched {
		result[model] = count
	}
	return result, nil
}
func (r *allocatorUploadRepository) RouteUnmatched(ctx context.Context, routes map[string]BaiduNetdiskUploadRoute, limit int) (BaiduNetdiskUploadRoutingResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.routeCalls++
	r.routeLimit = limit
	r.routes = make(map[string]BaiduNetdiskUploadRoute, len(routes))
	for model, route := range routes {
		r.routes[model] = route
	}
	r.contextObservation = allocatorContextObservation{value: ctx.Value(r.contextKey), err: ctx.Err()}
	return r.routeResult, r.routeErr
}

func (r *allocatorUploadRepository) contextSnapshot() allocatorContextObservation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.contextObservation
}

func (r *allocatorUploadRepository) routingSnapshot() (map[string]BaiduNetdiskUploadRoute, int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	routes := make(map[string]BaiduNetdiskUploadRoute, len(r.routes))
	for model, route := range r.routes {
		routes[model] = route
	}
	return routes, r.routeLimit, r.routeCalls
}

func (r *allocatorUploadRepository) countCallSnapshot() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.countCalls
}
func (r *allocatorUploadRepository) EnsureItem(_ context.Context, item BaiduNetdiskUploadItem) (BaiduNetdiskUploadItem, error) {
	return item, nil
}
func (r *allocatorUploadRepository) ListItems(context.Context, int64, []BaiduNetdiskUploadItemStatus, int) ([]BaiduNetdiskUploadItem, error) {
	return nil, nil
}
func (r *allocatorUploadRepository) UpdateItem(context.Context, BaiduNetdiskUploadItem, BaiduNetdiskUploadItemStatus) (bool, error) {
	return true, nil
}
func (r *allocatorUploadRepository) CreateJob(context.Context, BaiduNetdiskUploadJob) (BaiduNetdiskUploadJob, error) {
	return BaiduNetdiskUploadJob{}, nil
}
func (r *allocatorUploadRepository) ListJobs(context.Context, int64, []BaiduNetdiskUploadJobStatus, int) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}
func (r *allocatorUploadRepository) UpdateJob(context.Context, BaiduNetdiskUploadJob, BaiduNetdiskUploadJobStatus) (bool, error) {
	return true, nil
}
func (r *allocatorUploadRepository) ListJobsForItems(context.Context, []int64) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}
func (r *allocatorUploadRepository) ListParts(context.Context, int64) ([]BaiduNetdiskUploadPart, error) {
	return nil, nil
}
func (r *allocatorUploadRepository) UpsertPart(context.Context, BaiduNetdiskUploadPart) error {
	return nil
}

type allocatorModelGroupRepository struct {
	*fakePackagerModelGroupRepository
	findErr error
}

type allocatorRoutingGroupRepository struct {
	BaiduNetdiskModelGroupRepository
	mu                 sync.Mutex
	groups             map[string]BaiduNetdiskModelGroup
	errs               map[string]error
	calls              []string
	listed             []BaiduNetdiskModelGroup
	listErr            error
	listCalls          int
	contextKey         any
	contextObservation allocatorContextObservation
}

func (r *allocatorRoutingGroupRepository) List(ctx context.Context) ([]BaiduNetdiskModelGroup, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listCalls++
	r.contextObservation = allocatorContextObservation{value: ctx.Value(r.contextKey), err: ctx.Err()}
	return append([]BaiduNetdiskModelGroup(nil), r.listed...), r.listErr
}

func (r *allocatorRoutingGroupRepository) FindByModel(ctx context.Context, model string) (BaiduNetdiskModelGroup, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, model)
	r.contextObservation = allocatorContextObservation{value: ctx.Value(r.contextKey), err: ctx.Err()}
	if err := r.errs[model]; err != nil {
		return BaiduNetdiskModelGroup{}, err
	}
	group, ok := r.groups[model]
	if !ok {
		return BaiduNetdiskModelGroup{}, sql.ErrNoRows
	}
	return group, nil
}

func (r *allocatorRoutingGroupRepository) callSnapshot() ([]string, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...), r.listCalls
}

func (r *allocatorRoutingGroupRepository) contextSnapshot() allocatorContextObservation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.contextObservation
}

type allocatorRoutingAccountRepository struct {
	BaiduNetdiskAccountRepository
	mu                 sync.Mutex
	accounts           map[int64]BaiduNetdiskAccount
	errs               map[int64]error
	calls              []int64
	listed             []BaiduNetdiskAccount
	listErr            error
	listCalls          int
	contextKey         any
	contextObservation allocatorContextObservation
}

func (r *allocatorRoutingAccountRepository) List(ctx context.Context) ([]BaiduNetdiskAccount, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listCalls++
	r.contextObservation = allocatorContextObservation{value: ctx.Value(r.contextKey), err: ctx.Err()}
	return append([]BaiduNetdiskAccount(nil), r.listed...), r.listErr
}

func (r *allocatorRoutingAccountRepository) Get(ctx context.Context, id int64) (BaiduNetdiskAccount, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, id)
	r.contextObservation = allocatorContextObservation{value: ctx.Value(r.contextKey), err: ctx.Err()}
	if err := r.errs[id]; err != nil {
		return BaiduNetdiskAccount{}, err
	}
	account, ok := r.accounts[id]
	if !ok {
		return BaiduNetdiskAccount{}, sql.ErrNoRows
	}
	return account, nil
}

func (r *allocatorRoutingAccountRepository) contextSnapshot() allocatorContextObservation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.contextObservation
}

func (r *allocatorRoutingAccountRepository) callSnapshot() ([]int64, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64(nil), r.calls...), r.listCalls
}

type allocatorUnsupportedRoutingRepository struct {
	allocatorNoopUploadRepository
}

type allocatorUnmatchedRoutingUploadRepository struct {
	allocatorNoopUploadRepository
	mu     sync.Mutex
	result BaiduNetdiskUploadRoutingResult
	err    error
	calls  int
}

func (r *allocatorUnmatchedRoutingUploadRepository) RouteUnmatched(context.Context, map[string]BaiduNetdiskUploadRoute, int) (BaiduNetdiskUploadRoutingResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return r.result, r.err
}

func (r *allocatorUnmatchedRoutingUploadRepository) callSnapshot() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type allocatorNoopUploadRepository struct{}

func (allocatorNoopUploadRepository) EnsureItem(context.Context, BaiduNetdiskUploadItem) (BaiduNetdiskUploadItem, error) {
	return BaiduNetdiskUploadItem{}, nil
}
func (allocatorNoopUploadRepository) ListItems(context.Context, int64, []BaiduNetdiskUploadItemStatus, int) ([]BaiduNetdiskUploadItem, error) {
	return nil, nil
}
func (allocatorNoopUploadRepository) UpdateItem(context.Context, BaiduNetdiskUploadItem, BaiduNetdiskUploadItemStatus) (bool, error) {
	return false, nil
}
func (allocatorNoopUploadRepository) CreateJob(context.Context, BaiduNetdiskUploadJob) (BaiduNetdiskUploadJob, error) {
	return BaiduNetdiskUploadJob{}, nil
}
func (allocatorNoopUploadRepository) ListJobs(context.Context, int64, []BaiduNetdiskUploadJobStatus, int) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}
func (allocatorNoopUploadRepository) UpdateJob(context.Context, BaiduNetdiskUploadJob, BaiduNetdiskUploadJobStatus) (bool, error) {
	return false, nil
}
func (allocatorNoopUploadRepository) ListJobsForItems(context.Context, []int64) ([]BaiduNetdiskUploadJob, error) {
	return nil, nil
}
func (allocatorNoopUploadRepository) ListParts(context.Context, int64) ([]BaiduNetdiskUploadPart, error) {
	return nil, nil
}
func (allocatorNoopUploadRepository) UpsertPart(context.Context, BaiduNetdiskUploadPart) error {
	return nil
}

type allocatorContextObservation struct {
	value any
	err   error
}

func (r *allocatorModelGroupRepository) FindByModel(context.Context, string) (BaiduNetdiskModelGroup, error) {
	if r.findErr != nil {
		return BaiduNetdiskModelGroup{}, r.findErr
	}
	return r.fakePackagerModelGroupRepository.FindByModel(context.Background(), "")
}
