package requestaudit

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRuntimeConfigDefaultsCaptureDisabled(t *testing.T) {
	cfg := DefaultRuntimeConfig()
	require.False(t, cfg.CaptureEnabled)
	require.Equal(t, RuntimeConfigVersion, cfg.Version)
	require.Equal(t, 30, cfg.RetentionDays)
}

func TestRuntimeConfigNormalizesModelAllowlist(t *testing.T) {
	cfg := RuntimeConfig{ModelAllowlist: []string{" GPT-4o ", "gpt-4o", "Claude-3.5", ""}}
	normalized, err := NormalizeRuntimeConfig(cfg)
	require.NoError(t, err)
	require.Equal(t, []string{"gpt-4o", "claude-3.5"}, normalized.ModelAllowlist)
}

func TestRuntimeConfigDeduplicatesExcludedUserIDs(t *testing.T) {
	cfg := RuntimeConfig{ExcludedUserIDs: []int64{42, 7, 42, 7, 99}}
	normalized, err := NormalizeRuntimeConfig(cfg)
	require.NoError(t, err)
	require.Equal(t, []int64{42, 7, 99}, normalized.ExcludedUserIDs)
}

func TestRuntimeConfigRetentionDaysAllowsZeroAndPositiveRejectsNegative(t *testing.T) {
	for _, days := range []int{0, 1, 365} {
		normalized, err := NormalizeRuntimeConfig(RuntimeConfig{RetentionDays: days})
		require.NoError(t, err)
		require.Equal(t, days, normalized.RetentionDays)
	}
	_, err := NormalizeRuntimeConfig(RuntimeConfig{RetentionDays: -1})
	require.ErrorIs(t, err, ErrInvalidRetentionDays)
}

func TestRuntimeConfigSnapshotUsesRuntimeCaptureSwitchOnly(t *testing.T) {
	store := NewSnapshotStore(false)
	_, err := store.Publish(RuntimeConfig{
		CaptureEnabled:          true,
		CaptureUpstreamRequests: true,
		CaptureStreamEvents:     true,
		ModelAllowlist:          []string{"gpt-4o"},
	})
	require.NoError(t, err)
	snapshot := store.Current()
	require.True(t, snapshot.CaptureEnabled())
	require.True(t, snapshot.CaptureUpstreamRequests())
	require.True(t, snapshot.CaptureStreamEvents())
	require.True(t, snapshot.AllowsModel("gpt-4o"))
}

func TestRuntimeConfigSnapshotEmptyModelAllowlistAllowsEveryModel(t *testing.T) {
	store := NewSnapshotStore(true)
	_, err := store.Publish(RuntimeConfig{CaptureEnabled: true, ModelAllowlist: []string{}})
	require.NoError(t, err)

	require.True(t, store.Current().AllowsModel("gpt-4o"))
	require.True(t, store.Current().AllowsModel("claude-sonnet-4"))
}

func TestRuntimeConfigSnapshotConcurrentReads(t *testing.T) {
	store := NewSnapshotStore(true)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				if i%2 == 0 {
					_, _ = store.Publish(RuntimeConfig{CaptureEnabled: j%2 == 0, ModelAllowlist: []string{"GPT-4o", "gpt-4o"}})
					continue
				}
				snapshot := store.Current()
				_ = snapshot.CaptureEnabled()
				_ = snapshot.AllowsModel("gpt-4o")
				_ = snapshot.ExcludesUser(42)
			}
		}(i)
	}
	wg.Wait()
}

func TestRuntimeConfigDecodeRejectsNullAndTrailingValues(t *testing.T) {
	_, err := DecodeRuntimeConfig("null")
	require.ErrorIs(t, err, ErrRuntimeConfigCorrupt)
	_, err = DecodeRuntimeConfig(`{"version":1} {"version":1}`)
	require.ErrorIs(t, err, ErrRuntimeConfigCorrupt)
}

func TestRuntimeConfigSnapshotReturnsMutableCopiesOnly(t *testing.T) {
	store := NewSnapshotStore(true)
	_, err := store.Publish(RuntimeConfig{
		CaptureEnabled:  true,
		ModelAllowlist:  []string{"gpt-4o"},
		ExcludedUserIDs: []int64{42},
	})
	require.NoError(t, err)
	cfg := store.Current().RuntimeConfig()
	cfg.ModelAllowlist[0] = "changed"
	cfg.ExcludedUserIDs[0] = 7
	require.True(t, store.Current().AllowsModel("gpt-4o"))
	require.True(t, store.Current().ExcludesUser(42))
}
