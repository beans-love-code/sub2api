package service

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
)

type baiduNetdiskModelGroupContextKey struct{}

func TestBaiduNetdiskModelGroupRouteUnmatchedCreateUsesSavedModelsOnce(t *testing.T) {
	saved := BaiduNetdiskModelGroup{
		ID:        41,
		Name:      "saved group",
		AccountID: 9,
		RemoteDir: "saved/models",
		Enabled:   true,
		Models:    []string{"saved-alpha", "saved-beta"},
	}
	repo := &capturingModelGroupRepository{createResult: &saved}
	router := &capturingBaiduNetdiskUnmatchedRouter{}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api"}}
	service := NewBaiduNetdiskModelGroupService(repo, accounts, router)
	ctx := context.WithValue(context.Background(), baiduNetdiskModelGroupContextKey{}, "create")

	created, err := service.Create(ctx, BaiduNetdiskModelGroup{
		Name:      "request group",
		AccountID: 9,
		RemoteDir: "request/models",
		Enabled:   true,
		Models:    []string{"request-model"},
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if !reflect.DeepEqual(created, saved) {
		t.Fatalf("Create() group = %+v, want saved group %+v", created, saved)
	}
	calls, routedCtx, models, limit := router.snapshot()
	var routedContextValue any
	if routedCtx != nil {
		routedContextValue = routedCtx.Value(baiduNetdiskModelGroupContextKey{})
	}
	if calls != 1 || routedContextValue != "create" || !reflect.DeepEqual(models, saved.Models) || limit != 1000 {
		t.Fatalf("RouteUnmatched() calls=%d ctx=%v models=%v limit=%d, want one call with saved models and limit 1000", calls, routedContextValue, models, limit)
	}
}

func TestBaiduNetdiskModelGroupRouteUnmatchedUpdateUsesSavedModelsOnce(t *testing.T) {
	saved := BaiduNetdiskModelGroup{
		ID:        42,
		Name:      "saved group",
		AccountID: 9,
		RemoteDir: "saved/models",
		Enabled:   true,
		Models:    []string{"saved-alpha", "saved-beta"},
	}
	repo := &capturingModelGroupRepository{updateResult: &saved}
	router := &capturingBaiduNetdiskUnmatchedRouter{}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api"}}
	service := NewBaiduNetdiskModelGroupService(repo, accounts, router)
	ctx := context.WithValue(context.Background(), baiduNetdiskModelGroupContextKey{}, "update")

	updated, err := service.Update(ctx, BaiduNetdiskModelGroup{
		ID:        42,
		Name:      "request group",
		AccountID: 9,
		RemoteDir: "request/models",
		Enabled:   true,
		Models:    []string{"request-model"},
	})
	if err != nil {
		t.Fatalf("Update() error = %v", err)
	}
	if !reflect.DeepEqual(updated, saved) {
		t.Fatalf("Update() group = %+v, want saved group %+v", updated, saved)
	}
	calls, routedCtx, models, limit := router.snapshot()
	var routedContextValue any
	if routedCtx != nil {
		routedContextValue = routedCtx.Value(baiduNetdiskModelGroupContextKey{})
	}
	if calls != 1 || routedContextValue != "update" || !reflect.DeepEqual(models, saved.Models) || limit != 1000 {
		t.Fatalf("RouteUnmatched() calls=%d ctx=%v models=%v limit=%d, want one call with saved models and limit 1000", calls, routedContextValue, models, limit)
	}
}

func TestBaiduNetdiskModelGroupRouteUnmatchedRunsForDisabledGroup(t *testing.T) {
	saved := BaiduNetdiskModelGroup{ID: 43, AccountID: 9, RemoteDir: "models", Enabled: false, Models: []string{"saved-model"}}
	repo := &capturingModelGroupRepository{createResult: &saved}
	router := &capturingBaiduNetdiskUnmatchedRouter{}
	service := NewBaiduNetdiskModelGroupService(
		repo,
		&fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9}},
		router,
	)

	_, err := service.Create(context.Background(), BaiduNetdiskModelGroup{
		AccountID: 9,
		RemoteDir: "models",
		Enabled:   false,
		Models:    []string{"request-model"},
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if calls, _, _, _ := router.snapshot(); calls != 1 {
		t.Fatalf("RouteUnmatched() calls = %d, want 1 for disabled group", calls)
	}
}

func TestBaiduNetdiskModelGroupRouteUnmatchedSkipsRepositoryErrors(t *testing.T) {
	wantErr := errors.New("save failed")
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9}}

	t.Run("create", func(t *testing.T) {
		repo := &capturingModelGroupRepository{createErr: wantErr}
		router := &capturingBaiduNetdiskUnmatchedRouter{}
		service := NewBaiduNetdiskModelGroupService(repo, accounts, router)

		_, err := service.Create(context.Background(), BaiduNetdiskModelGroup{AccountID: 9, RemoteDir: "models", Models: []string{"model"}})
		if !errors.Is(err, wantErr) {
			t.Fatalf("Create() error = %v, want %v", err, wantErr)
		}
		if calls, _, _, _ := router.snapshot(); calls != 0 {
			t.Fatalf("RouteUnmatched() calls = %d, want 0 after create failure", calls)
		}
	})

	t.Run("update", func(t *testing.T) {
		repo := &capturingModelGroupRepository{updateErr: wantErr}
		router := &capturingBaiduNetdiskUnmatchedRouter{}
		service := NewBaiduNetdiskModelGroupService(repo, accounts, router)

		_, err := service.Update(context.Background(), BaiduNetdiskModelGroup{ID: 1, AccountID: 9, RemoteDir: "models", Models: []string{"model"}})
		if !errors.Is(err, wantErr) {
			t.Fatalf("Update() error = %v, want %v", err, wantErr)
		}
		if calls, _, _, _ := router.snapshot(); calls != 0 {
			t.Fatalf("RouteUnmatched() calls = %d, want 0 after update failure", calls)
		}
	})
}

func TestBaiduNetdiskModelGroupRouteUnmatchedSkipsValidationErrors(t *testing.T) {
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9}}

	t.Run("create", func(t *testing.T) {
		repo := &capturingModelGroupRepository{}
		router := &capturingBaiduNetdiskUnmatchedRouter{}
		service := NewBaiduNetdiskModelGroupService(repo, accounts, router)

		_, err := service.Create(context.Background(), BaiduNetdiskModelGroup{AccountID: 9, RemoteDir: "/absolute", Models: []string{"model"}})
		if err == nil {
			t.Fatal("Create() accepted an absolute remote directory")
		}
		if calls, _, _, _ := router.snapshot(); calls != 0 {
			t.Fatalf("RouteUnmatched() calls = %d, want 0 after create validation failure", calls)
		}
		if repo.createCallCount() != 0 {
			t.Fatalf("Create() repository calls = %d, want 0 after validation failure", repo.createCallCount())
		}
	})

	t.Run("update", func(t *testing.T) {
		repo := &capturingModelGroupRepository{}
		router := &capturingBaiduNetdiskUnmatchedRouter{}
		service := NewBaiduNetdiskModelGroupService(repo, accounts, router)

		_, err := service.Update(context.Background(), BaiduNetdiskModelGroup{AccountID: 9, RemoteDir: "models", Models: []string{"model"}})
		if err == nil {
			t.Fatal("Update() accepted a missing group id")
		}
		if calls, _, _, _ := router.snapshot(); calls != 0 {
			t.Fatalf("RouteUnmatched() calls = %d, want 0 after update validation failure", calls)
		}
		if repo.updateCallCount() != 0 {
			t.Fatalf("Update() repository calls = %d, want 0 after validation failure", repo.updateCallCount())
		}
	})
}

func TestBaiduNetdiskModelGroupRouteUnmatchedReturnsSavedGroupOnRoutingError(t *testing.T) {
	wantErr := errors.New("routing failed")
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9}}

	tests := []struct {
		name string
		run  func(*BaiduNetdiskModelGroupService) (BaiduNetdiskModelGroup, error)
		repo *capturingModelGroupRepository
	}{
		{
			name: "create",
			repo: &capturingModelGroupRepository{createResult: &BaiduNetdiskModelGroup{ID: 44, AccountID: 9, Models: []string{"saved-model"}}},
			run: func(service *BaiduNetdiskModelGroupService) (BaiduNetdiskModelGroup, error) {
				return service.Create(context.Background(), BaiduNetdiskModelGroup{AccountID: 9, RemoteDir: "models", Models: []string{"request-model"}})
			},
		},
		{
			name: "update",
			repo: &capturingModelGroupRepository{updateResult: &BaiduNetdiskModelGroup{ID: 45, AccountID: 9, Models: []string{"saved-model"}}},
			run: func(service *BaiduNetdiskModelGroupService) (BaiduNetdiskModelGroup, error) {
				return service.Update(context.Background(), BaiduNetdiskModelGroup{ID: 45, AccountID: 9, RemoteDir: "models", Models: []string{"request-model"}})
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			router := &capturingBaiduNetdiskUnmatchedRouter{err: wantErr}
			service := NewBaiduNetdiskModelGroupService(test.repo, accounts, router)

			got, err := test.run(service)
			if !errors.Is(err, wantErr) || !strings.Contains(err.Error(), "模型组已保存") {
				t.Fatalf("write error = %v, want wrapped partial-success error", err)
			}
			var warning *BaiduNetdiskModelGroupRoutingWarning
			if !errors.As(err, &warning) {
				t.Fatalf("write error type = %T, want BaiduNetdiskModelGroupRoutingWarning", err)
			}
			if strings.Contains(err.Error(), wantErr.Error()) {
				t.Fatalf("write error leaked routing failure detail: %v", err)
			}
			var saved BaiduNetdiskModelGroup
			if test.repo.createResult != nil {
				saved = *test.repo.createResult
			} else {
				saved = *test.repo.updateResult
			}
			if !reflect.DeepEqual(got, saved) {
				t.Fatalf("write group = %+v, want saved group %+v", got, saved)
			}
			if calls, _, _, _ := router.snapshot(); calls != 1 {
				t.Fatalf("RouteUnmatched() calls = %d, want 1", calls)
			}
		})
	}
}

func TestBaiduNetdiskModelGroupRouteUnmatchedSkipsEmptySavedModels(t *testing.T) {
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9}}

	tests := []struct {
		name string
		run  func(*BaiduNetdiskModelGroupService) (BaiduNetdiskModelGroup, error)
		repo *capturingModelGroupRepository
	}{
		{
			name: "create",
			repo: &capturingModelGroupRepository{createResult: &BaiduNetdiskModelGroup{ID: 46, AccountID: 9}},
			run: func(service *BaiduNetdiskModelGroupService) (BaiduNetdiskModelGroup, error) {
				return service.Create(context.Background(), BaiduNetdiskModelGroup{AccountID: 9, RemoteDir: "models", Models: []string{"request-model"}})
			},
		},
		{
			name: "update",
			repo: &capturingModelGroupRepository{updateResult: &BaiduNetdiskModelGroup{ID: 47, AccountID: 9}},
			run: func(service *BaiduNetdiskModelGroupService) (BaiduNetdiskModelGroup, error) {
				return service.Update(context.Background(), BaiduNetdiskModelGroup{ID: 47, AccountID: 9, RemoteDir: "models", Models: []string{"request-model"}})
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			router := &capturingBaiduNetdiskUnmatchedRouter{err: errors.New("must not be called")}
			service := NewBaiduNetdiskModelGroupService(test.repo, accounts, router)

			_, err := test.run(service)
			if err != nil {
				t.Fatalf("write error = %v", err)
			}
			if calls, _, _, _ := router.snapshot(); calls != 0 {
				t.Fatalf("RouteUnmatched() calls = %d, want 0 for empty saved models", calls)
			}
		})
	}
}

func TestBaiduNetdiskModelGroupRouteUnmatchedReadOperationsDoNotRequireRouter(t *testing.T) {
	t.Run("only groups required", func(t *testing.T) {
		repo := &capturingModelGroupRepository{listResult: []BaiduNetdiskModelGroup{{ID: 1, Models: []string{"model"}}}}
		service := &BaiduNetdiskModelGroupService{groups: repo}

		groups, err := service.List(context.Background())
		if err != nil || !reflect.DeepEqual(groups, repo.listResult) {
			t.Fatalf("List() groups=%v error=%v, want repository result", groups, err)
		}
		if err := service.Delete(context.Background(), 1); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		deleteCalls, listCalls := repo.readCallCounts()
		if deleteCalls != 1 || listCalls != 1 {
			t.Fatalf("repository delete calls=%d list calls=%d, want one each", deleteCalls, listCalls)
		}
	})

	t.Run("router not called", func(t *testing.T) {
		repo := &capturingModelGroupRepository{}
		router := &capturingBaiduNetdiskUnmatchedRouter{err: errors.New("must not be called")}
		service := &BaiduNetdiskModelGroupService{groups: repo, router: router}

		if _, err := service.List(context.Background()); err != nil {
			t.Fatalf("List() error = %v", err)
		}
		if err := service.Delete(context.Background(), 1); err != nil {
			t.Fatalf("Delete() error = %v", err)
		}
		if calls, _, _, _ := router.snapshot(); calls != 0 {
			t.Fatalf("RouteUnmatched() calls = %d, want 0 for read operations", calls)
		}
	})
}

func TestBaiduNetdiskModelGroupRouteUnmatchedRequiresRouterForWrites(t *testing.T) {
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api"}}

	t.Run("create", func(t *testing.T) {
		repo := &capturingModelGroupRepository{}
		service := &BaiduNetdiskModelGroupService{groups: repo, accounts: accounts}

		_, err := service.Create(context.Background(), BaiduNetdiskModelGroup{
			Name:      "group",
			AccountID: 9,
			RemoteDir: "models/gpt-5",
			Models:    []string{"gpt-5"},
		})
		if err == nil || !strings.Contains(err.Error(), "unavailable") {
			t.Fatalf("Create() error = %v, want service unavailable", err)
		}
		if calls := repo.createCallCount(); calls != 0 {
			t.Fatalf("Create() repository calls = %d, want 0", calls)
		}
	})

	t.Run("update", func(t *testing.T) {
		repo := &capturingModelGroupRepository{}
		service := &BaiduNetdiskModelGroupService{groups: repo, accounts: accounts}

		_, err := service.Update(context.Background(), BaiduNetdiskModelGroup{
			ID:        1,
			Name:      "group",
			AccountID: 9,
			RemoteDir: "models/gpt-5",
			Models:    []string{"gpt-5"},
		})
		if err == nil || !strings.Contains(err.Error(), "unavailable") {
			t.Fatalf("Update() error = %v, want service unavailable", err)
		}
		if calls := repo.updateCallCount(); calls != 0 {
			t.Fatalf("Update() repository calls = %d, want 0", calls)
		}
	})

	t.Run("typed nil", func(t *testing.T) {
		repo := &capturingModelGroupRepository{}
		var router *RequestAuditUploadAllocator
		service := NewBaiduNetdiskModelGroupService(repo, accounts, router)

		_, err := service.Create(context.Background(), BaiduNetdiskModelGroup{
			Name:      "group",
			AccountID: 9,
			RemoteDir: "models/gpt-5",
			Models:    []string{"gpt-5"},
		})
		if err == nil || !strings.Contains(err.Error(), "unavailable") {
			t.Fatalf("Create() error = %v, want service unavailable", err)
		}
		if calls := repo.createCallCount(); calls != 0 {
			t.Fatalf("Create() repository calls = %d, want 0 for typed-nil router", calls)
		}
	})
}

func TestBaiduNetdiskModelGroupCreatePreservesDisabledState(t *testing.T) {
	repo := &capturingModelGroupRepository{}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api"}}
	service := NewBaiduNetdiskModelGroupService(repo, accounts, &capturingBaiduNetdiskUnmatchedRouter{})

	created, err := service.Create(context.Background(), BaiduNetdiskModelGroup{
		Name:      "disabled group",
		AccountID: 9,
		RemoteDir: "models/gpt-5",
		Enabled:   false,
		Models:    []string{"gpt-5"},
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if created.Enabled || repo.createdSnapshot().Enabled {
		t.Fatal("Create() forced a disabled model group to enabled")
	}
}

func TestBaiduNetdiskModelGroupRejectsAbsoluteRemoteDirectory(t *testing.T) {
	repo := &capturingModelGroupRepository{}
	accounts := &fakePackagerAccountRepository{account: BaiduNetdiskAccount{ID: 9, RemoteRoot: "/apps/sub2api"}}
	service := NewBaiduNetdiskModelGroupService(repo, accounts, &capturingBaiduNetdiskUnmatchedRouter{})

	_, err := service.Create(context.Background(), BaiduNetdiskModelGroup{
		Name:      "invalid group",
		AccountID: 9,
		RemoteDir: "/apps/another-app/models",
		Enabled:   true,
		Models:    []string{"gpt-5"},
	})
	if err == nil {
		t.Fatal("Create() accepted an absolute remote directory")
	}
}

type capturingModelGroupRepository struct {
	mu           sync.Mutex
	created      BaiduNetdiskModelGroup
	createResult *BaiduNetdiskModelGroup
	updateResult *BaiduNetdiskModelGroup
	listResult   []BaiduNetdiskModelGroup
	createErr    error
	updateErr    error
	createCalls  int
	updateCalls  int
	deleteCalls  int
	listCalls    int
}

func (r *capturingModelGroupRepository) Create(_ context.Context, group BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.createCalls++
	r.created = cloneBaiduNetdiskModelGroup(group)
	if r.createErr != nil {
		return BaiduNetdiskModelGroup{}, r.createErr
	}
	if r.createResult != nil {
		return cloneBaiduNetdiskModelGroup(*r.createResult), nil
	}
	return cloneBaiduNetdiskModelGroup(group), nil
}
func (r *capturingModelGroupRepository) Update(_ context.Context, group BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.updateCalls++
	if r.updateErr != nil {
		return BaiduNetdiskModelGroup{}, r.updateErr
	}
	if r.updateResult != nil {
		return cloneBaiduNetdiskModelGroup(*r.updateResult), nil
	}
	return cloneBaiduNetdiskModelGroup(group), nil
}
func (r *capturingModelGroupRepository) Delete(context.Context, int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deleteCalls++
	return nil
}
func (r *capturingModelGroupRepository) List(context.Context) ([]BaiduNetdiskModelGroup, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listCalls++
	groups := make([]BaiduNetdiskModelGroup, len(r.listResult))
	for i, group := range r.listResult {
		groups[i] = cloneBaiduNetdiskModelGroup(group)
	}
	return groups, nil
}
func (r *capturingModelGroupRepository) FindByModel(context.Context, string) (BaiduNetdiskModelGroup, error) {
	return BaiduNetdiskModelGroup{}, sql.ErrNoRows
}

func (r *capturingModelGroupRepository) createCallCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.createCalls
}

func (r *capturingModelGroupRepository) updateCallCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.updateCalls
}

func (r *capturingModelGroupRepository) readCallCounts() (int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deleteCalls, r.listCalls
}

func (r *capturingModelGroupRepository) createdSnapshot() BaiduNetdiskModelGroup {
	r.mu.Lock()
	defer r.mu.Unlock()
	return cloneBaiduNetdiskModelGroup(r.created)
}

type capturingBaiduNetdiskUnmatchedRouter struct {
	mu     sync.Mutex
	calls  int
	ctx    context.Context
	models []string
	limit  int
	err    error
}

func (r *capturingBaiduNetdiskUnmatchedRouter) RouteUnmatched(ctx context.Context, models []string, limit int) (BaiduNetdiskUploadRoutingResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	r.ctx = ctx
	r.models = append([]string(nil), models...)
	r.limit = limit
	return BaiduNetdiskUploadRoutingResult{}, r.err
}

func (r *capturingBaiduNetdiskUnmatchedRouter) snapshot() (int, context.Context, []string, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls, r.ctx, append([]string(nil), r.models...), r.limit
}

func cloneBaiduNetdiskModelGroup(group BaiduNetdiskModelGroup) BaiduNetdiskModelGroup {
	group.Models = append([]string(nil), group.Models...)
	return group
}
