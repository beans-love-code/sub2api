package service

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
)

type BaiduNetdiskModelGroupService struct {
	groups   BaiduNetdiskModelGroupRepository
	accounts BaiduNetdiskAccountRepository
	router   BaiduNetdiskUnmatchedRouter
}

type BaiduNetdiskUnmatchedRouter interface {
	RouteUnmatched(context.Context, []string, int) (BaiduNetdiskUploadRoutingResult, error)
}

const baiduNetdiskModelGroupRoutingLimit = 1000

const baiduNetdiskModelGroupRoutingWarningMessage = "部分待匹配记录暂未重新路由，请稍后重试"

type BaiduNetdiskModelGroupRoutingWarning struct {
	cause error
}

func (e *BaiduNetdiskModelGroupRoutingWarning) Error() string {
	return "模型组已保存，但" + baiduNetdiskModelGroupRoutingWarningMessage
}

func (e *BaiduNetdiskModelGroupRoutingWarning) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (e *BaiduNetdiskModelGroupRoutingWarning) UserMessage() string {
	return baiduNetdiskModelGroupRoutingWarningMessage
}

func NewBaiduNetdiskModelGroupService(groups BaiduNetdiskModelGroupRepository, accounts BaiduNetdiskAccountRepository, router BaiduNetdiskUnmatchedRouter) *BaiduNetdiskModelGroupService {
	return &BaiduNetdiskModelGroupService{groups: groups, accounts: accounts, router: router}
}

func (s *BaiduNetdiskModelGroupService) Create(ctx context.Context, group BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error) {
	if s == nil || s.groups == nil || s.accounts == nil || baiduNetdiskUnmatchedRouterUnavailable(s.router) {
		return BaiduNetdiskModelGroup{}, errors.New("model group service is unavailable")
	}
	if _, err := s.accounts.Get(ctx, group.AccountID); err != nil {
		return BaiduNetdiskModelGroup{}, fmt.Errorf("target account: %w", err)
	}
	models, err := normalizeExactModels(group.Models)
	if err != nil {
		return BaiduNetdiskModelGroup{}, err
	}
	remoteDir := strings.TrimSpace(group.RemoteDir)
	if remoteDir == "" {
		remoteDir = "models"
	}
	remoteDir, err = cleanRemoteDir(remoteDir)
	if err != nil {
		return BaiduNetdiskModelGroup{}, err
	}
	group.RemoteDir = remoteDir
	group.Models = models
	for _, model := range group.Models {
		if existing, err := s.groups.FindByModel(ctx, model); err == nil && existing.ID != group.ID {
			return BaiduNetdiskModelGroup{}, fmt.Errorf("model %q already belongs to group %q", model, existing.Name)
		}
	}
	saved, err := s.groups.Create(ctx, group)
	if err != nil {
		return BaiduNetdiskModelGroup{}, err
	}
	return s.routeUnmatchedAfterSave(ctx, saved)
}

func (s *BaiduNetdiskModelGroupService) Update(ctx context.Context, group BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error) {
	if s == nil || s.groups == nil || s.accounts == nil || baiduNetdiskUnmatchedRouterUnavailable(s.router) {
		return BaiduNetdiskModelGroup{}, errors.New("model group service is unavailable")
	}
	if group.ID <= 0 {
		return BaiduNetdiskModelGroup{}, errors.New("group id is required")
	}
	if _, err := s.accounts.Get(ctx, group.AccountID); err != nil {
		return BaiduNetdiskModelGroup{}, err
	}
	models, err := normalizeExactModels(group.Models)
	if err != nil {
		return BaiduNetdiskModelGroup{}, err
	}
	remoteDir := strings.TrimSpace(group.RemoteDir)
	if remoteDir == "" {
		remoteDir = "models"
	}
	remoteDir, err = cleanRemoteDir(remoteDir)
	if err != nil {
		return BaiduNetdiskModelGroup{}, err
	}
	for _, model := range models {
		if existing, err := s.groups.FindByModel(ctx, model); err == nil && existing.ID != group.ID {
			return BaiduNetdiskModelGroup{}, fmt.Errorf("model %q already belongs to group %q", model, existing.Name)
		}
	}
	group.Models = models
	group.RemoteDir = remoteDir
	saved, err := s.groups.Update(ctx, group)
	if err != nil {
		return BaiduNetdiskModelGroup{}, err
	}
	return s.routeUnmatchedAfterSave(ctx, saved)
}

func (s *BaiduNetdiskModelGroupService) routeUnmatchedAfterSave(ctx context.Context, saved BaiduNetdiskModelGroup) (BaiduNetdiskModelGroup, error) {
	if len(saved.Models) == 0 {
		return saved, nil
	}
	if _, err := s.router.RouteUnmatched(ctx, saved.Models, baiduNetdiskModelGroupRoutingLimit); err != nil {
		return saved, &BaiduNetdiskModelGroupRoutingWarning{cause: err}
	}
	return saved, nil
}

func baiduNetdiskUnmatchedRouterUnavailable(router BaiduNetdiskUnmatchedRouter) bool {
	if router == nil {
		return true
	}
	value := reflect.ValueOf(router)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func (s *BaiduNetdiskModelGroupService) Delete(ctx context.Context, id int64) error {
	if s == nil || s.groups == nil {
		return errors.New("model group service is unavailable")
	}
	return s.groups.Delete(ctx, id)
}

func (s *BaiduNetdiskModelGroupService) List(ctx context.Context) ([]BaiduNetdiskModelGroup, error) {
	if s == nil || s.groups == nil {
		return nil, errors.New("model group service is unavailable")
	}
	return s.groups.List(ctx)
}

func normalizeExactModels(models []string) ([]string, error) {
	seen := make(map[string]struct{}, len(models))
	result := make([]string, 0, len(models))
	for _, model := range models {
		model = strings.TrimSpace(model)
		if model == "" {
			continue
		}
		if strings.ContainsAny(model, "*?[](){}^$\\") {
			return nil, fmt.Errorf("model %q must use exact matching", model)
		}
		if _, ok := seen[model]; ok {
			return nil, fmt.Errorf("duplicate model %q", model)
		}
		seen[model] = struct{}{}
		result = append(result, model)
	}
	if len(result) == 0 {
		return nil, errors.New("at least one exact model is required")
	}
	return result, nil
}
