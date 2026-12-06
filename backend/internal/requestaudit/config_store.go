package requestaudit

import (
	"strings"
	"sync/atomic"
)

// Snapshot is immutable after construction. Its maps and config slices are
// private so callers cannot mutate data concurrently with hot-path readers.
type Snapshot struct {
	config                  RuntimeConfig
	staticEnabled           bool
	effectiveCaptureEnabled bool
	modelAllowlist          map[string]struct{}
	excludedUserIDs         map[int64]struct{}
}

func (s *Snapshot) RuntimeConfig() RuntimeConfig {
	if s == nil {
		return DefaultRuntimeConfig()
	}
	return cloneRuntimeConfig(s.config)
}

func (s *Snapshot) StaticEnabled() bool {
	return s != nil && s.staticEnabled
}

func (s *Snapshot) CaptureEnabled() bool {
	return s != nil && s.effectiveCaptureEnabled
}

func (s *Snapshot) CaptureUpstreamRequests() bool {
	return s != nil && s.config.CaptureUpstreamRequests && s.effectiveCaptureEnabled
}

func (s *Snapshot) CaptureStreamEvents() bool {
	return s != nil && s.config.CaptureStreamEvents && s.effectiveCaptureEnabled
}

func (s *Snapshot) RetentionDays() int {
	if s == nil {
		return DefaultRuntimeConfig().RetentionDays
	}
	return s.config.RetentionDays
}

func (s *Snapshot) AllowsModel(model string) bool {
	if s == nil || !s.effectiveCaptureEnabled {
		return false
	}
	if len(s.modelAllowlist) == 0 {
		return true
	}
	_, ok := s.modelAllowlist[strings.ToLower(strings.TrimSpace(model))]
	return ok
}

func (s *Snapshot) ExcludesUser(userID int64) bool {
	if s == nil {
		return false
	}
	_, ok := s.excludedUserIDs[userID]
	return ok
}

// SnapshotStore atomically publishes complete snapshots. A request reads one
// pointer and never takes a lock or reaches the settings database.
type SnapshotStore struct {
	staticEnabled bool
	current       atomic.Pointer[Snapshot]
}

func NewSnapshotStore(staticEnabled bool) *SnapshotStore {
	store := &SnapshotStore{staticEnabled: staticEnabled}
	store.current.Store(buildSnapshot(staticEnabled, DefaultRuntimeConfig()))
	return store
}

func (s *SnapshotStore) Current() *Snapshot {
	if s == nil {
		return nil
	}
	return s.current.Load()
}

func (s *SnapshotStore) Publish(cfg RuntimeConfig) (*Snapshot, error) {
	if s == nil {
		return nil, ErrSnapshotStoreUnavailable
	}
	normalized, err := NormalizeRuntimeConfig(cfg)
	if err != nil {
		return nil, err
	}
	snapshot := buildSnapshot(s.staticEnabled, normalized)
	s.current.Store(snapshot)
	return snapshot, nil
}

func buildSnapshot(staticEnabled bool, cfg RuntimeConfig) *Snapshot {
	normalized, err := NormalizeRuntimeConfig(cfg)
	if err != nil {
		normalized = DefaultRuntimeConfig()
	}
	models := make(map[string]struct{}, len(normalized.ModelAllowlist))
	for _, model := range normalized.ModelAllowlist {
		models[model] = struct{}{}
	}
	users := make(map[int64]struct{}, len(normalized.ExcludedUserIDs))
	for _, userID := range normalized.ExcludedUserIDs {
		users[userID] = struct{}{}
	}
	return &Snapshot{
		config:                  cloneRuntimeConfig(normalized),
		staticEnabled:           staticEnabled,
		effectiveCaptureEnabled: normalized.CaptureEnabled,
		modelAllowlist:          models,
		excludedUserIDs:         users,
	}
}
