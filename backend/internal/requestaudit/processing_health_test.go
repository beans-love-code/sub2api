package requestaudit

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCollectSpoolStateCountsDiskStatesAndOldestPending(t *testing.T) {
	root := t.TempDir()
	shard := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(shard, 0o750))
	now := time.Date(2026, time.August, 18, 12, 0, 0, 0, time.UTC)
	writeSpoolStateFile := func(name string, modifiedAt time.Time) {
		path := filepath.Join(shard, name)
		require.NoError(t, os.WriteFile(path, []byte("state"), 0o640))
		require.NoError(t, os.Chtimes(path, modifiedAt, modifiedAt))
	}

	writeSpoolStateFile("fresh.open", now.Add(-10*time.Second))
	writeSpoolStateFile("stale.open", now.Add(-2*time.Hour))
	writeSpoolStateFile("waiting.ready", now.Add(-30*time.Minute))
	writeSpoolStateFile("working.processing", now.Add(-20*time.Minute))
	writeSpoolStateFile("retry.failed", now.Add(-10*time.Minute))
	writeSpoolStateFile("isolated.quarantine", now.Add(-time.Hour))
	writeSpoolStateFile("ignored.discard", now.Add(-time.Hour))

	snapshot, err := collectSpoolState(root, time.Hour, now)

	require.NoError(t, err)
	require.Equal(t, int64(2), snapshot.Open)
	require.Equal(t, int64(1), snapshot.StaleOpen)
	require.Equal(t, int64(1), snapshot.Ready)
	require.Equal(t, int64(1), snapshot.Processing)
	require.Equal(t, int64(1), snapshot.Failed)
	require.Equal(t, int64(1), snapshot.Quarantine)
	require.Equal(t, int64(4), snapshot.Pending)
	require.NotNil(t, snapshot.OldestPendingAt)
	require.Equal(t, now.Add(-2*time.Hour), *snapshot.OldestPendingAt)
	require.Equal(t, int64(2*60*60), snapshot.OldestPendingAgeSeconds)
}

func TestCollectSpoolStateReturnsEmptySnapshotWhenSpoolIsMissing(t *testing.T) {
	snapshot, err := collectSpoolState(filepath.Join(t.TempDir(), "missing"), time.Hour, time.Now().UTC())

	require.NoError(t, err)
	require.Zero(t, snapshot.Open)
	require.Zero(t, snapshot.Pending)
	require.Nil(t, snapshot.OldestPendingAt)
}

func TestSpoolStateSnapshotOmitsMissingOldestTimestamp(t *testing.T) {
	payload, err := json.Marshal(SpoolStateSnapshot{})

	require.NoError(t, err)
	require.NotContains(t, string(payload), "oldest_pending_at")
}

func TestProcessingRateWindowRequiresMatureSampleSpan(t *testing.T) {
	window := newProcessingRateWindow(30 * time.Second)
	startedAt := time.Date(2026, time.August, 18, 12, 0, 0, 0, time.UTC)

	first := window.Observe(startedAt, 100, 80, 12)
	immature := window.Observe(startedAt.Add(29*time.Second), 129, 109, 12)
	mature := window.Observe(startedAt.Add(30*time.Second), 130, 110, 12)

	require.False(t, first.Ready)
	require.False(t, immature.Ready)
	require.True(t, mature.Ready)
	require.Equal(t, int64(30), mature.WindowSeconds)
	require.InDelta(t, 1, mature.IncomingPerSecond, 0.0001)
	require.InDelta(t, 1, mature.CompletionPerSecond, 0.0001)
	require.InDelta(t, 0, mature.NetPerSecond, 0.0001)
	require.Nil(t, mature.ETASEconds)
}

func TestProcessingRateWindowCalculatesETAFromNetDrainRate(t *testing.T) {
	window := newProcessingRateWindow(30 * time.Second)
	startedAt := time.Date(2026, time.August, 18, 12, 0, 0, 0, time.UTC)
	window.Observe(startedAt, 10, 20, 12)

	rates := window.Observe(startedAt.Add(30*time.Second), 40, 110, 12)

	require.True(t, rates.Ready)
	require.InDelta(t, 1, rates.IncomingPerSecond, 0.0001)
	require.InDelta(t, 3, rates.CompletionPerSecond, 0.0001)
	require.InDelta(t, -2, rates.NetPerSecond, 0.0001)
	require.NotNil(t, rates.ETASEconds)
	require.Equal(t, int64(6), *rates.ETASEconds)
}

func TestProcessingRateWindowResetsWhenCountersMoveBackwards(t *testing.T) {
	window := newProcessingRateWindow(30 * time.Second)
	startedAt := time.Date(2026, time.August, 18, 12, 0, 0, 0, time.UTC)
	window.Observe(startedAt, 100, 80, 12)
	require.True(t, window.Observe(startedAt.Add(30*time.Second), 130, 110, 12).Ready)

	reset := window.Observe(startedAt.Add(35*time.Second), 2, 1, 12)

	require.False(t, reset.Ready)
	require.Zero(t, reset.WindowSeconds)
}

func TestDeriveProcessingHealthPrioritizesBlockedAndBacklogGrowth(t *testing.T) {
	tests := []struct {
		name             string
		spool            SpoolStateSnapshot
		rates            ProcessingRateSnapshot
		started          bool
		infrastructureOK bool
		hasError         bool
		wantState        string
		wantIssue        string
	}{
		{
			name:             "quarantine blocks processing",
			spool:            SpoolStateSnapshot{Quarantine: 1, Pending: 1},
			started:          true,
			infrastructureOK: true,
			wantState:        processingHealthBlocked,
			wantIssue:        "quarantine",
		},
		{
			name:             "caught up has no backlog",
			spool:            SpoolStateSnapshot{},
			started:          true,
			infrastructureOK: true,
			wantState:        processingHealthCaughtUp,
		},
		{
			name:             "mature growing backlog cannot catch up",
			spool:            SpoolStateSnapshot{Pending: 10},
			rates:            ProcessingRateSnapshot{Ready: true, NetPerSecond: 0.5},
			started:          true,
			infrastructureOK: true,
			wantState:        processingHealthCannotCatchUp,
			wantIssue:        "backlog_growing",
		},
		{
			name:             "immature backlog is catching up",
			spool:            SpoolStateSnapshot{Pending: 10},
			started:          true,
			infrastructureOK: true,
			wantState:        processingHealthCatchingUp,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := deriveProcessingHealth(test.spool, test.rates, test.started, test.infrastructureOK, test.hasError)
			require.Equal(t, test.wantState, got.State)
			if test.wantIssue != "" {
				require.Contains(t, got.Issues, test.wantIssue)
			}
		})
	}
}

func TestManagerProcessingStatusUsesDiskPendingAndTimestampsErrors(t *testing.T) {
	root := t.TempDir()
	shard := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(shard, 0o750))
	ready := filepath.Join(shard, "pending.ready")
	require.NoError(t, os.WriteFile(ready, []byte("ready"), 0o640))

	manager := NewManager(nil, nil, nil)
	manager.static.Enabled = true
	manager.static.RootDir = root
	manager.static.StaleOpenAfterSeconds = 60
	manager.queue = make(chan auditQueueItem, 8)
	manager.queue <- auditQueueItem{path: "memory-only.ready", base: "memory-only"}

	status := manager.ProcessingStatus()
	require.Equal(t, int64(1), status.SpoolState.Pending)
	require.Equal(t, 1, status.QueueDepth)
	require.Equal(t, processingHealthCatchingUp, status.Health.State)

	generation := manager.setError(errors.New("scanner failed"))
	status = manager.ProcessingStatus()
	require.Equal(t, "scanner failed", status.LastError)
	require.NotNil(t, status.LastErrorAt)
	require.Equal(t, generation, manager.clearErrorIfCurrent(generation))
	status = manager.ProcessingStatus()
	require.Empty(t, status.LastError)
	require.Nil(t, status.LastErrorAt)
}

func TestManagerErrorGenerationProtectsNewerError(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	first := manager.setError(errors.New("first"))
	manager.setError(errors.New("second"))

	require.Zero(t, manager.clearErrorIfCurrent(first))
	status := manager.ProcessingStatus()
	require.Equal(t, "second", status.LastError)
}

func TestManagerErrorClearsOnlyTheSourceThatRecovered(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	manager.setErrorFrom(managerErrorSourceScan, errors.New("scan failed"))
	manager.clearErrorSource(managerErrorSourceScan)
	require.Empty(t, manager.ProcessingStatus().LastError)

	manager.setErrorFrom(managerErrorSourceScan, errors.New("scan failed again"))
	manager.setErrorFrom(managerErrorSourceFinalize, errors.New("finalize failed"))
	manager.clearErrorSource(managerErrorSourceScan)

	require.Equal(t, "finalize failed", manager.ProcessingStatus().LastError)
}
