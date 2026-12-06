package requestaudit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFinalizerWritesV2FileThenUpsertsIndex(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "req-finalize")
	repo := &memoryFileRepository{}
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo, MaxRecordBytes: 1 << 20})

	require.NoError(t, finalizer.Process(context.Background(), ready, false))
	require.Len(t, repo.upserts, 1)
	index := repo.upserts[0]
	require.False(t, filepath.IsAbs(index.FilePath))
	finalPath := filepath.Join(root, index.FilePath)
	body, err := os.ReadFile(finalPath)
	require.NoError(t, err)
	digest := sha256.Sum256(body)
	require.Equal(t, hex.EncodeToString(digest[:]), index.SHA256)
	require.Equal(t, int64(len(body)), index.FileSize)
	var record RecordV2
	require.NoError(t, json.Unmarshal(body, &record))
	require.Equal(t, "req-finalize", record.RequestID)
	require.Equal(t, "gpt-4o", record.Route.RequestedModel)
	require.Equal(t, 200, record.Runtime.StatusCode)
	require.Equal(t, `{"model":"gpt-4o"}`, string(record.Request.Raw.Value))
	require.Equal(t, FinalTextDerived, record.Response.FinalText.Mode)
	require.Equal(t, FinalTextSourceResponseRaw, record.Response.FinalText.Source)
	require.Empty(t, record.Response.FinalText.Value)
	_, err = os.Stat(ready)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestFinalizerProcessUsesBatchUpsert(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "batch-process")
	repo := &memoryFileRepository{}
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo})

	require.NoError(t, finalizer.Process(context.Background(), ready, false))
	require.Zero(t, repo.singleUpserts)
	require.Equal(t, 1, repo.batchCalls)
	require.Len(t, repo.upserts, 1)
}

func TestFinalizerStopWaitsForAdmittedSubmitBeforeDraining(t *testing.T) {
	root := t.TempDir()
	repo := newBlockingDrainRepository()
	t.Cleanup(repo.Release)
	type finalizerResult struct {
		base string
		err  error
	}
	results := make(chan finalizerResult, 4)
	finalizer := NewFinalizer(FinalizerOptions{
		RootDir: root, Repository: repo, BatchSize: 1, FlushInterval: time.Hour,
	})
	runCtx, cancelRun := context.WithCancel(context.Background())
	require.NoError(t, finalizer.StartCoordinator(runCtx, func(base string, err error) {
		results <- finalizerResult{base: base, err: err}
	}))
	paths := []string{
		createFinalizerTestSpool(t, root, "admitted-active"),
		createFinalizerTestSpool(t, root, "admitted-buffered"),
		createFinalizerTestSpool(t, root, "admitted-before-stop"),
	}
	prepared := make([]*preparedFinalization, 0, len(paths))
	for _, path := range paths {
		item, err := finalizer.Prepare(runCtx, path, false)
		require.NoError(t, err)
		prepared = append(prepared, item)
	}
	require.NoError(t, finalizer.Submit(runCtx, spoolBase(paths[0]), prepared[0]))
	select {
	case <-repo.started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active admitted request audit batch")
	}
	require.NoError(t, finalizer.Submit(runCtx, spoolBase(paths[1]), prepared[1]))

	submitObserved := make(chan struct{})
	submitRelease := make(chan struct{})
	submitDone := make(chan error, 1)
	go func() {
		submitDone <- finalizer.Submit(&blockingDoneContext{
			Context: context.Background(), observed: submitObserved, release: submitRelease,
		}, spoolBase(paths[2]), prepared[2])
	}()
	select {
	case <-submitObserved:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for admitted request audit Submit")
	}

	stopCtx, cancelStop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelStop()
	stopDone := make(chan error, 1)
	go func() { stopDone <- finalizer.StopCoordinator(stopCtx) }()
	require.Eventually(t, func() bool {
		finalizer.coordinatorMu.Lock()
		defer finalizer.coordinatorMu.Unlock()
		return finalizer.coordinatorStopping
	}, time.Second, time.Millisecond)
	cancelRun()
	require.Eventually(t, func() bool {
		return len(finalizer.coordinatorIn) == 0
	}, time.Second, time.Millisecond)
	require.ErrorIs(t, <-stopDone, context.DeadlineExceeded)
	prematureStop := false
	select {
	case <-finalizer.coordinatorDone:
		prematureStop = true
	case <-time.After(20 * time.Millisecond):
	}
	close(submitRelease)
	require.NoError(t, <-submitDone)
	select {
	case <-finalizer.coordinatorDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for admitted request audit drain after Stop timeout")
	}
	require.NoError(t, finalizer.StopCoordinator(context.Background()))
	if prematureStop {
		_ = finalizer.failPrepared(prepared[2], errors.New("coordinator stopped before admitted Submit"))
		t.Fatal("coordinator stopped before an admitted Submit completed")
	}

	counts := make(map[string]int)
	resultErrors := make(map[string]error)
	for index := 0; index < 3; index++ {
		result := <-results
		counts[result.base]++
		resultErrors[result.base] = result.err
	}
	for _, path := range paths {
		require.Equal(t, 1, counts[spoolBase(path)])
	}
	require.ErrorIs(t, resultErrors[spoolBase(paths[0])], context.Canceled)
	require.ErrorIs(t, resultErrors[spoolBase(paths[1])], context.DeadlineExceeded)
	require.ErrorIs(t, resultErrors[spoolBase(paths[2])], context.DeadlineExceeded)
	select {
	case extra := <-results:
		t.Fatalf("admitted request audit Submit completed more than once: %+v", extra)
	case <-time.After(20 * time.Millisecond):
	}
	for _, path := range paths {
		base := spoolBase(path)
		require.NoFileExists(t, base+".processing")
		failedPath := base + ".failed"
		require.FileExists(t, failedPath)
		requireFinalizerSpoolUnlocked(t, failedPath)
	}

	repo.Release()
	select {
	case <-repo.returned:
	case <-time.After(time.Second):
		t.Fatal("timed out cleaning up admitted request audit repository")
	}
}

func TestFinalizerCanceledSubmitReleasesFullInputAdmission(t *testing.T) {
	root := t.TempDir()
	repo := newBlockingDrainRepository()
	t.Cleanup(repo.Release)
	type finalizerResult struct {
		base string
		err  error
	}
	results := make(chan finalizerResult, 4)
	finalizer := NewFinalizer(FinalizerOptions{
		RootDir: root, Repository: repo, BatchSize: 1, FlushInterval: time.Hour,
	})
	runCtx, cancelRun := context.WithCancel(context.Background())
	require.NoError(t, finalizer.StartCoordinator(runCtx, func(base string, err error) {
		results <- finalizerResult{base: base, err: err}
	}))
	paths := []string{
		createFinalizerTestSpool(t, root, "full-submit-active"),
		createFinalizerTestSpool(t, root, "full-submit-buffered"),
		createFinalizerTestSpool(t, root, "full-submit-canceled"),
	}
	prepared := make([]*preparedFinalization, 0, len(paths))
	for _, path := range paths {
		item, err := finalizer.Prepare(runCtx, path, false)
		require.NoError(t, err)
		prepared = append(prepared, item)
	}
	require.NoError(t, finalizer.Submit(runCtx, spoolBase(paths[0]), prepared[0]))
	select {
	case <-repo.started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active request audit batch")
	}
	require.NoError(t, finalizer.Submit(runCtx, spoolBase(paths[1]), prepared[1]))

	submitObserved := make(chan struct{})
	submitCtx, cancelSubmit := context.WithCancel(context.Background())
	submitDone := make(chan error, 1)
	go func() {
		submitDone <- finalizer.Submit(&observedContext{
			Context: submitCtx, observed: submitObserved,
		}, spoolBase(paths[2]), prepared[2])
	}()
	select {
	case <-submitObserved:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for full-channel request audit Submit")
	}

	cancelSubmit()
	require.ErrorIs(t, <-submitDone, context.Canceled)
	stopDone := make(chan error, 1)
	go func() { stopDone <- finalizer.StopCoordinator(context.Background()) }()
	cancelRun()
	require.NoError(t, <-stopDone)

	counts := make(map[string]int)
	for index := 0; index < 2; index++ {
		result := <-results
		counts[result.base]++
	}
	require.Equal(t, 1, counts[spoolBase(paths[0])])
	require.Equal(t, 1, counts[spoolBase(paths[1])])
	require.Zero(t, counts[spoolBase(paths[2])])
	failedPath := spoolBase(paths[2]) + ".failed"
	require.FileExists(t, failedPath)
	requireFinalizerSpoolUnlocked(t, failedPath)

	repo.Release()
	select {
	case <-repo.returned:
	case <-time.After(time.Second):
		t.Fatal("timed out cleaning up full-channel request audit repository")
	}
}

func TestFinalizerCoordinatorCannotRestartAfterStop(t *testing.T) {
	finalizer := NewFinalizer(FinalizerOptions{RootDir: t.TempDir(), Repository: &memoryFileRepository{}})
	require.NoError(t, finalizer.StartCoordinator(context.Background(), nil))
	require.NoError(t, finalizer.StopCoordinator(context.Background()))
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, finalizer.StartCoordinator(canceledCtx, nil), errFinalizerCoordinatorStopped)
}

func TestFinalizerStopCoordinatorDrainsWithAlreadyExpiredInitialContext(t *testing.T) {
	root := t.TempDir()
	repo := &memoryFileRepository{}
	finalizer := NewFinalizer(FinalizerOptions{
		RootDir: root, Repository: repo, BatchSize: 100, FlushInterval: time.Hour,
	})
	runCtx, cancelRun := context.WithCancel(context.Background())
	require.NoError(t, finalizer.StartCoordinator(runCtx, nil))
	ready := createFinalizerTestSpool(t, root, "already-expired-drain")
	prepared, err := finalizer.Prepare(runCtx, ready, false)
	require.NoError(t, err)
	require.NoError(t, finalizer.Submit(runCtx, spoolBase(ready), prepared))
	cancelRun()

	expiredCtx, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	require.ErrorIs(t, finalizer.StopCoordinator(expiredCtx), context.DeadlineExceeded)
	select {
	case <-finalizer.coordinatorDone:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("already expired initial Stop context did not stop the request audit coordinator")
	}
	require.NoError(t, finalizer.StopCoordinator(context.Background()))
	require.Zero(t, repo.batchCalls)
	require.NoFileExists(t, spoolBase(ready)+".processing")
	failedPath := spoolBase(ready) + ".failed"
	require.FileExists(t, failedPath)
	requireFinalizerSpoolUnlocked(t, failedPath)
}

func TestFinalizerStopCoordinatorExitsWhenRepositoryIgnoresDrainContext(t *testing.T) {
	root := t.TempDir()
	repo := newBlockingDrainRepository()
	t.Cleanup(repo.Release)
	results := make(chan error, 2)
	finalizer := NewFinalizer(FinalizerOptions{
		RootDir: root, Repository: repo, BatchSize: 100, FlushInterval: time.Hour,
	})
	runCtx, cancelRun := context.WithCancel(context.Background())
	require.NoError(t, finalizer.StartCoordinator(runCtx, func(_ string, err error) {
		results <- err
	}))
	ready := createFinalizerTestSpool(t, root, "blocked-drain-writer")
	prepared, err := finalizer.Prepare(runCtx, ready, false)
	require.NoError(t, err)
	require.NoError(t, finalizer.Submit(runCtx, spoolBase(ready), prepared))
	cancelRun()

	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancelDrain()
	stopDone := make(chan error, 1)
	go func() { stopDone <- finalizer.StopCoordinator(drainCtx) }()
	select {
	case <-repo.started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for context-ignoring request audit repository")
	}
	require.ErrorIs(t, <-stopDone, context.DeadlineExceeded)
	select {
	case <-finalizer.coordinatorDone:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("context-ignoring repository blocked request audit coordinator shutdown")
	}
	resultErr := <-results
	require.ErrorIs(t, resultErr, context.DeadlineExceeded)
	require.NoFileExists(t, spoolBase(ready)+".processing")
	failedPath := spoolBase(ready) + ".failed"
	require.FileExists(t, failedPath)
	requireFinalizerSpoolUnlocked(t, failedPath)

	repo.Release()
	select {
	case <-repo.returned:
	case <-time.After(time.Second):
		t.Fatal("timed out cleaning up context-ignoring request audit repository")
	}
	select {
	case extraResult := <-results:
		t.Fatalf("late repository result completed request audit twice: %v", extraResult)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestFinalizerStopCoordinatorKeepsExistingValidDrainContext(t *testing.T) {
	root := t.TempDir()
	repo := newRetryDrainRepository()
	finalizer := NewFinalizer(FinalizerOptions{
		RootDir: root, Repository: repo, BatchSize: 1, FlushInterval: time.Hour,
	})
	runCtx, cancelRun := context.WithCancel(context.Background())
	require.NoError(t, finalizer.StartCoordinator(runCtx, nil))
	first := createFinalizerTestSpool(t, root, "concurrent-stop-first")
	second := createFinalizerTestSpool(t, root, "concurrent-stop-second")
	for index, path := range []string{first, second} {
		prepared, err := finalizer.Prepare(runCtx, path, false)
		require.NoError(t, err)
		require.NoError(t, finalizer.Submit(runCtx, spoolBase(path), prepared))
		if index == 0 {
			select {
			case <-repo.firstStarted:
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for first concurrent Stop batch")
			}
		}
	}
	cancelRun()
	observed := make(chan struct{})
	validBaseCtx, cancelValidStop := context.WithTimeout(context.Background(), time.Second)
	defer cancelValidStop()
	validStopCtx := &observedContext{Context: validBaseCtx, observed: observed}
	validStopDone := make(chan error, 1)
	go func() { validStopDone <- finalizer.StopCoordinator(validStopCtx) }()
	select {
	case <-observed:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for valid concurrent Stop context")
	}
	canceledCtx, cancelCanceledStop := context.WithCancel(context.Background())
	cancelCanceledStop()
	require.ErrorIs(t, finalizer.StopCoordinator(canceledCtx), context.Canceled)
	close(repo.releaseFirst)
	select {
	case err := <-validStopDone:
		require.NoError(t, err)
	case <-time.After(300 * time.Millisecond):
		require.NoError(t, finalizer.StopCoordinator(context.Background()))
		t.Fatal("canceled concurrent Stop replaced the valid drain context")
	}
	require.NoError(t, <-repo.secondContextErr)
	require.NoFileExists(t, spoolBase(second)+".failed")
}

func TestFinalizerStopCoordinatorUsesInitialDrainContextForOverlappingStops(t *testing.T) {
	root := t.TempDir()
	repo := newDeadlineDrainRepository()
	finalizer := NewFinalizer(FinalizerOptions{
		RootDir: root, Repository: repo, BatchSize: 100, FlushInterval: time.Hour,
	})
	runCtx, cancelRun := context.WithCancel(context.Background())
	require.NoError(t, finalizer.StartCoordinator(runCtx, nil))
	ready := createFinalizerTestSpool(t, root, "overlapping-stop")
	prepared, err := finalizer.Prepare(runCtx, ready, false)
	require.NoError(t, err)
	require.NoError(t, finalizer.Submit(runCtx, spoolBase(ready), prepared))
	cancelRun()
	shortBaseCtx, cancelShortStop := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelShortStop()
	shortStopDone := make(chan error, 1)
	go func() { shortStopDone <- finalizer.StopCoordinator(shortBaseCtx) }()
	select {
	case <-repo.started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial overlapping Stop drain")
	}
	longObserved := make(chan struct{})
	longStopDone := make(chan error, 1)
	go func() {
		longStopDone <- finalizer.StopCoordinator(&observedContext{Context: context.Background(), observed: longObserved})
	}()
	select {
	case <-longObserved:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for long overlapping Stop context")
	}
	require.ErrorIs(t, <-shortStopDone, context.DeadlineExceeded)
	select {
	case err := <-longStopDone:
		require.NoError(t, err)
	case <-time.After(300 * time.Millisecond):
		t.Fatal("long overlapping Stop did not observe coordinator completion")
	}
	require.ErrorIs(t, <-repo.contextErr, context.DeadlineExceeded)
	require.FileExists(t, spoolBase(ready)+".failed")
}

func TestFinalizerStopCoordinatorDrainsLegacyWriterOneItemAtATime(t *testing.T) {
	root := t.TempDir()
	repo := &failSecondLegacyRepository{}
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo, FlushInterval: time.Hour})
	runCtx, cancelRun := context.WithCancel(context.Background())
	require.NoError(t, finalizer.StartCoordinator(runCtx, nil))
	cancelRun()
	first := createFinalizerTestSpool(t, root, "legacy-drain-first")
	second := createFinalizerTestSpool(t, root, "legacy-drain-second")
	for _, path := range []string{first, second} {
		prepared, err := finalizer.Prepare(context.Background(), path, false)
		require.NoError(t, err)
		require.NoError(t, finalizer.Submit(context.Background(), spoolBase(path), prepared))
	}

	require.NoError(t, finalizer.StopCoordinator(context.Background()))
	require.Equal(t, 2, repo.calls)
	require.NoFileExists(t, spoolBase(first)+".processing")
	require.NoFileExists(t, spoolBase(first)+".failed")
	require.FileExists(t, spoolBase(second)+".failed")
}

func TestFinalizerLoadsFactsFromLockedClaimHandle(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "claim-handle-reader")
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: &memoryFileRepository{}})
	claim, err := finalizer.claim(ready, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, closeSpoolFile(claim.file, claim.lock)) })
	displaced := spoolBase(claim.path) + ".displaced"
	require.NoError(t, os.Rename(claim.path, displaced))

	facts, err := finalizer.loadFactsFromReader(claim.file, false)

	require.NoError(t, err)
	require.Equal(t, "claim-handle-reader", facts.metadata.RequestID)
}

func TestDeriveAuditAssociationsUsesStablePriority(t *testing.T) {
	tests := []struct {
		name       string
		metadata   MetadataV2
		body       string
		wantID     string
		wantSource string
	}{
		{
			name:       "header wins",
			metadata:   MetadataV2{SessionID: "header-session", SessionSource: "header:x-session-id"},
			body:       `{"session_id":"body-session","prompt_cache_key":"prompt-session"}`,
			wantID:     "header-session",
			wantSource: "header:x-session-id",
		},
		{name: "body session", body: `{"session_id":"body-session","metadata":{"session_id":"metadata-session"}}`, wantID: "body-session", wantSource: "body:session_id"},
		{name: "body conversation", body: `{"conversation_id":"conversation-session"}`, wantID: "conversation-session", wantSource: "body:conversation_id"},
		{name: "metadata thread", body: `{"metadata":{"thread_id":"thread-session"}}`, wantID: "thread-session", wantSource: "body:metadata.thread_id"},
		{
			name:       "claude code legacy user",
			body:       `{"metadata":{"user_id":"user_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef_account_550e8400-e29b-41d4-a716-446655440000_session_c72554f2-1234-5678-abcd-123456789abc"}}`,
			wantID:     "c72554f2-1234-5678-abcd-123456789abc",
			wantSource: "body:metadata.user_id",
		},
		{
			name:       "claude code json user",
			body:       `{"metadata":{"user_id":"{\"device_id\":\"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\",\"account_uuid\":\"\",\"session_id\":\"123e4567-e89b-12d3-a456-426614174000\"}"}}`,
			wantID:     "123e4567-e89b-12d3-a456-426614174000",
			wantSource: "body:metadata.user_id",
		},
		{name: "ordinary metadata user ignored", body: `{"metadata":{"user_id":"ordinary-user"}}`},
		{name: "invalid metadata user falls back", body: `{"metadata":{"user_id":"user_invalid"},"prompt_cache_key":"prompt-session"}`, wantID: "prompt-session", wantSource: "body:prompt_cache_key"},
		{name: "prompt fallback", body: `{"prompt_cache_key":"prompt-session"}`, wantID: "prompt-session", wantSource: "body:prompt_cache_key"},
		{name: "invalid higher priority falls back", body: `{"session_id":"bad\u0000session","prompt_cache_key":"prompt-session"}`, wantID: "prompt-session", wantSource: "body:prompt_cache_key"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := deriveAuditAssociations(test.metadata, []byte(test.body))
			require.Equal(t, test.wantID, got.SessionID)
			require.Equal(t, test.wantSource, got.SessionSource)
		})
	}
}

func TestDeriveAuditAssociationsKeepsPreviousResponseIDIndependent(t *testing.T) {
	got := deriveAuditAssociations(MetadataV2{}, []byte(`{"previous_response_id":"response-41"}`))

	require.Empty(t, got.SessionID)
	require.Empty(t, got.SessionSource)
	require.Equal(t, "response-41", got.PreviousResponseID)
}

func TestDeriveAuditAssociationsRejectsInvalidUTF8RawIdentifiers(t *testing.T) {
	withInvalidByte := func(prefix, suffix string) []byte {
		body := append([]byte(prefix), 0xff)
		return append(body, []byte(suffix)...)
	}
	tests := []struct {
		name       string
		body       []byte
		wantID     string
		wantSource string
	}{
		{
			name: "top-level session",
			body: withInvalidByte(`{"session_id":"bad-`, `"}`),
		},
		{
			name:       "top-level session falls back",
			body:       withInvalidByte(`{"session_id":"bad-`, `","prompt_cache_key":"prompt-session"}`),
			wantID:     "prompt-session",
			wantSource: "body:prompt_cache_key",
		},
		{
			name: "metadata session",
			body: withInvalidByte(`{"metadata":{"session_id":"bad-`, `"}}`),
		},
		{
			name:       "metadata session falls back",
			body:       withInvalidByte(`{"metadata":{"session_id":"bad-`, `"},"prompt_cache_key":"prompt-session"}`),
			wantID:     "prompt-session",
			wantSource: "body:prompt_cache_key",
		},
		{
			name: "claude code metadata user",
			body: withInvalidByte(
				`{"metadata":{"user_id":"{\"device_id\":\"device-`,
				`\",\"account_uuid\":\"\",\"session_id\":\"123e4567-e89b-12d3-a456-426614174000\"}"}}`,
			),
		},
		{
			name: "claude code metadata user falls back",
			body: withInvalidByte(
				`{"metadata":{"user_id":"{\"device_id\":\"device-`,
				`\",\"account_uuid\":\"\",\"session_id\":\"123e4567-e89b-12d3-a456-426614174000\"}"},"prompt_cache_key":"prompt-session"}`,
			),
			wantID:     "prompt-session",
			wantSource: "body:prompt_cache_key",
		},
		{
			name:       "claude code inner replacement falls back",
			body:       []byte(`{"metadata":{"user_id":"{\"device_id\":\"\\ud800\",\"account_uuid\":\"\",\"session_id\":\"123e4567-e89b-12d3-a456-426614174000\"}"},"prompt_cache_key":"prompt-session"}`),
			wantID:     "prompt-session",
			wantSource: "body:prompt_cache_key",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := deriveAuditAssociations(MetadataV2{}, test.body)
			require.Equal(t, test.wantID, got.SessionID)
			require.Equal(t, test.wantSource, got.SessionSource)
		})
	}
}

func TestCompactRecordToLimitPreservesAssociationIdentifiersOnSuccess(t *testing.T) {
	record := NewRecordV2(MetadataV2{
		RequestID:          strings.Repeat("request-", 300),
		SessionID:          strings.Repeat("s", 150),
		SessionSource:      "header:x-claude-code-session-id",
		PromptCacheKey:     "prompt-cache-key-42",
		PreviousResponseID: "response-41",
		CreatedAt:          time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC),
	})
	record.Route.RequestedModel = strings.Repeat("model-", 300)
	wantSessionID := record.SessionID
	wantSessionSource := record.SessionSource
	wantPromptCacheKey := record.PromptCacheKey
	wantPreviousResponseID := record.PreviousResponseID

	body, err := compactRecordToLimit(&record, 1024)

	require.NoError(t, err)
	require.LessOrEqual(t, len(body), 1024)
	require.Equal(t, wantSessionID, record.SessionID)
	require.Equal(t, wantSessionSource, record.SessionSource)
	require.Equal(t, wantPromptCacheKey, record.PromptCacheKey)
	require.Equal(t, wantPreviousResponseID, record.PreviousResponseID)
}

func TestCompactRecordToLimitPreservesAssociationIdentifiersOnSizeError(t *testing.T) {
	record := NewRecordV2(MetadataV2{
		RequestID:          "request-size-error",
		SessionID:          strings.Repeat("s", 150),
		SessionSource:      "header:x-claude-code-session-id",
		PromptCacheKey:     "prompt-cache-key-42",
		PreviousResponseID: "response-41",
		CreatedAt:          time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC),
	})
	wantSessionID := record.SessionID
	wantSessionSource := record.SessionSource
	wantPromptCacheKey := record.PromptCacheKey
	wantPreviousResponseID := record.PreviousResponseID

	_, err := compactRecordToLimit(&record, 64)

	require.Error(t, err)
	require.Equal(t, wantSessionID, record.SessionID)
	require.Equal(t, wantSessionSource, record.SessionSource)
	require.Equal(t, wantPromptCacheKey, record.PromptCacheKey)
	require.Equal(t, wantPreviousResponseID, record.PreviousResponseID)
}

func TestFinalizerPersistsDerivedAssociationFields(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "derived-associations")
	require.NoError(t, err)
	metadata, err := json.Marshal(spoolMetadataRecord{
		MetadataV2: MetadataV2{RequestID: "derived-associations", CreatedAt: time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC)},
		Route:      RouteV2{Protocol: ProtocolOpenAI, Endpoint: "/v1/responses", RequestedModel: "gpt-5"},
	})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, metadata))
	require.NoError(t, writer.AppendString(spoolFrameRawRequest, `{"metadata":{"conversation_id":"conversation-42"},"prompt_cache_key":"cache-42","previous_response_id":"response-41"}`))
	completion, err := json.Marshal(RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: http.StatusOK})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, completion))
	ready, err := writer.Commit()
	require.NoError(t, err)
	repo := &memoryFileRepository{}

	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo})
	require.NoError(t, finalizer.Process(context.Background(), ready, false))
	require.Len(t, repo.upserts, 1)
	require.Equal(t, "conversation-42", repo.upserts[0].SessionID)
	require.Equal(t, "body:metadata.conversation_id", repo.upserts[0].SessionSource)

	body, err := os.ReadFile(filepath.Join(root, repo.upserts[0].FilePath))
	require.NoError(t, err)
	var record RecordV2
	require.NoError(t, json.Unmarshal(body, &record))
	require.Equal(t, DerivationVersionV2, record.DerivationVersion)
	require.Equal(t, "conversation-42", record.SessionID)
	require.Equal(t, "body:metadata.conversation_id", record.SessionSource)
	require.Equal(t, "cache-42", record.PromptCacheKey)
	require.Equal(t, "response-41", record.PreviousResponseID)
}

func TestFinalizerRecoveryPersistsDerivedAssociationFields(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "recovered-derived-associations")
	require.NoError(t, err)
	metadata, err := json.Marshal(spoolMetadataRecord{
		MetadataV2: MetadataV2{RequestID: "recovered-derived-associations", CreatedAt: time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC)},
		Route:      RouteV2{Protocol: ProtocolOpenAI, Endpoint: "/v1/responses", RequestedModel: "gpt-5"},
	})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, metadata))
	require.NoError(t, writer.AppendString(spoolFrameRawRequest, `{"thread_id":"thread-42","previous_response_id":"response-41"}`))
	openPath := writer.open
	require.NoError(t, writer.Close())
	repo := &memoryFileRepository{}

	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo})
	require.NoError(t, finalizer.Process(context.Background(), openPath, true))
	require.Len(t, repo.upserts, 1)
	require.Equal(t, "thread-42", repo.upserts[0].SessionID)
	require.Equal(t, "body:thread_id", repo.upserts[0].SessionSource)

	body, err := os.ReadFile(filepath.Join(root, repo.upserts[0].FilePath))
	require.NoError(t, err)
	var record RecordV2
	require.NoError(t, json.Unmarshal(body, &record))
	require.Equal(t, "thread-42", record.SessionID)
	require.Equal(t, "body:thread_id", record.SessionSource)
	require.Equal(t, "response-41", record.PreviousResponseID)
	require.True(t, record.Runtime.Interrupted)
}

func TestFinalizerPublishesRecorderBodyTruncatedAtCaptureLimit(t *testing.T) {
	root := t.TempDir()
	recorder, err := NewRecorder(RecorderOptions{
		RootDir:        root,
		RequestID:      "truncated-at-capture-limit",
		MaxRecordBytes: 1024,
		Metadata: MetadataV2{
			RequestID: "truncated-at-capture-limit",
			CreatedAt: time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC),
		},
	})
	require.NoError(t, err)
	body := recorder.WrapRequestBody(io.NopCloser(strings.NewReader(strings.Repeat("x", 2048))))
	_, err = io.Copy(io.Discard, body)
	require.NoError(t, err)
	require.True(t, recorder.Truncated())
	require.NoError(t, recorder.Finalize(RuntimeV2{
		Complete:         true,
		CompletionReason: "success",
		StatusCode:       http.StatusOK,
		Truncated:        true,
		TruncationReason: TruncationReasonSizeLimit,
	}))
	ready, err := filepath.Glob(filepath.Join(root, ".spool", "*", "*.ready"))
	require.NoError(t, err)
	require.Len(t, ready, 1)
	repo := &memoryFileRepository{}
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo, MaxRecordBytes: 1024})

	require.NoError(t, finalizer.Process(context.Background(), ready[0], false))
	require.Len(t, repo.upserts, 1)
	finalBody, err := os.ReadFile(filepath.Join(root, repo.upserts[0].FilePath))
	require.NoError(t, err)
	require.LessOrEqual(t, len(finalBody), 1024)
	require.LessOrEqual(t, repo.upserts[0].FileSize, int64(1024))
	var record RecordV2
	require.NoError(t, json.Unmarshal(finalBody, &record))
	require.True(t, record.Runtime.Truncated)
	require.Equal(t, TruncationReasonSizeLimit, record.Runtime.TruncationReason)
	require.NotNil(t, record.Request.Raw)
}

func TestFinalizerBoundsWholeRecordWithLargeMetadataAttemptsAndStreamEvents(t *testing.T) {
	const maxRecordBytes = 1024
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "whole-record-limit")
	require.NoError(t, err)
	metadata, err := json.Marshal(spoolMetadataRecord{
		MetadataV2: MetadataV2{
			RequestID: strings.Repeat("request-id-", 500), NodeID: strings.Repeat("node-id-", 500),
			CreatedAt: time.Now().UTC(),
		},
		Route: RouteV2{
			Protocol: "openai", Endpoint: "/v1/responses",
			RequestedModel: strings.Repeat("large-model-", 500), IsStream: true,
		},
		CapturePolicy: &spoolCapturePolicy{CaptureStreamEvents: true},
	})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, metadata))
	for attemptNo := 1; attemptNo <= 20; attemptNo++ {
		attempt, err := json.Marshal(UpstreamAttemptV2{
			Attempt: attemptNo, AccountID: int64(attemptNo),
			UpstreamModel: strings.Repeat("upstream-model-", 100), Outcome: UpstreamOutcomeError,
		})
		require.NoError(t, err)
		require.NoError(t, writer.Append(spoolFrameUpstreamAttemptStart, attempt))
	}
	response := []byte("event: response.output_text.delta\ndata: {\"delta\":\"" + strings.Repeat("x", 700) + "\"}\n\n" +
		"event: response.completed\ndata: {\"type\":\"response.completed\"}\n\n")
	require.LessOrEqual(t, len(response), maxRecordBytes)
	require.NoError(t, writer.Append(spoolFrameResponseChunk, response))
	completion, err := json.Marshal(RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: http.StatusOK})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, completion))
	ready, err := writer.Commit()
	require.NoError(t, err)
	repo := &memoryFileRepository{}
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo, MaxRecordBytes: maxRecordBytes})

	require.NoError(t, finalizer.Process(context.Background(), ready, false))
	require.Len(t, repo.upserts, 1)
	body, err := os.ReadFile(filepath.Join(root, repo.upserts[0].FilePath))
	require.NoError(t, err)
	require.LessOrEqual(t, len(body), maxRecordBytes)
	var record RecordV2
	require.NoError(t, json.Unmarshal(body, &record))
	require.True(t, record.Runtime.Truncated)
	require.Equal(t, TruncationReasonSizeLimit, record.Runtime.TruncationReason)
	require.LessOrEqual(t, len(record.Request.UpstreamAttempts), 1)
}

func TestFinalizerDoesNotOverwriteRepeatedRequestIDs(t *testing.T) {
	root := t.TempDir()
	first := createFinalizerTestSpool(t, root, "repeated-request-id")
	second := createFinalizerTestSpool(t, root, "repeated-request-id")
	repo := &memoryFileRepository{}
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo, MaxRecordBytes: 1 << 20})

	require.NoError(t, finalizer.Process(context.Background(), first, false))
	require.NoError(t, finalizer.Process(context.Background(), second, false))
	require.Len(t, repo.upserts, 2)
	require.NotEqual(t, repo.upserts[0].FilePath, repo.upserts[1].FilePath)
	require.FileExists(t, filepath.Join(root, repo.upserts[0].FilePath))
	require.FileExists(t, filepath.Join(root, repo.upserts[1].FilePath))
}

func TestFinalizerRejectsSymlinkedDestinationDirectory(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "openai")))
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: &memoryFileRepository{}})
	record := NewRecordV2(MetadataV2{RequestID: "symlinked-destination", CreatedAt: time.Now().UTC()})
	record.Route.Protocol = "openai"
	record.Route.RequestedModel = "gpt-4o"

	_, _, err := finalizer.writeFinal(record, []byte(`{"schema_version":2}`), filepath.Join(root, ".spool", "record.processing"))

	require.ErrorIs(t, err, ErrUnsafeFilePath)
	entries, readErr := os.ReadDir(outside)
	require.NoError(t, readErr)
	require.Empty(t, entries)
}

func TestFinalizerRejectsSymlinkedSpoolSource(t *testing.T) {
	root := t.TempDir()
	outsideRoot := t.TempDir()
	outsideReady := createFinalizerTestSpool(t, outsideRoot, "outside-source")
	outsideContents, err := os.ReadFile(outsideReady)
	require.NoError(t, err)
	linkDirectory := filepath.Join(root, ".spool", "00")
	require.NoError(t, os.MkdirAll(linkDirectory, 0o750))
	link := filepath.Join(linkDirectory, "linked.ready")
	require.NoError(t, os.Symlink(outsideReady, link))
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: &memoryFileRepository{}})

	err = finalizer.Process(context.Background(), link, false)

	require.Error(t, err)
	info, statErr := os.Lstat(link)
	require.NoError(t, statErr)
	require.NotZero(t, info.Mode()&os.ModeSymlink)
	gotOutside, readErr := os.ReadFile(outsideReady)
	require.NoError(t, readErr)
	require.Equal(t, outsideContents, gotOutside)
}

func TestFinalizerQuarantinesCorruptSpool(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, ".spool", "aa", "bad.ready")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte("not-a-spool"), 0o640))
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: &memoryFileRepository{}})

	err := finalizer.Process(context.Background(), path, false)
	require.Error(t, err)
	_, statErr := os.Stat(filepath.Join(filepath.Dir(path), "bad.quarantine"))
	require.NoError(t, statErr)
}

func TestFinalizerDoesNotOverwriteExistingQuarantine(t *testing.T) {
	root := t.TempDir()
	ready := filepath.Join(root, ".spool", "aa", "existing-quarantine.ready")
	require.NoError(t, os.MkdirAll(filepath.Dir(ready), 0o750))
	corrupt := []byte("not-a-spool")
	require.NoError(t, os.WriteFile(ready, corrupt, 0o640))
	base := spoolBase(ready)
	fixedQuarantine := base + ".quarantine"
	existing := []byte("existing-quarantine-owner")
	require.NoError(t, os.WriteFile(fixedQuarantine, existing, 0o640))
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: &memoryFileRepository{}})

	err := finalizer.Process(context.Background(), ready, false)

	require.Error(t, err)
	gotExisting, readErr := os.ReadFile(fixedQuarantine)
	require.NoError(t, readErr)
	require.Equal(t, existing, gotExisting)
	quarantines, globErr := filepath.Glob(base + "-processing-*.quarantine")
	require.NoError(t, globErr)
	require.Len(t, quarantines, 1)
	gotCorrupt, readErr := os.ReadFile(quarantines[0])
	require.NoError(t, readErr)
	require.Equal(t, corrupt, gotCorrupt)
}

func TestFinalizerDoesNotOverwriteExistingFailedSpool(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "existing-failed")
	base := spoolBase(ready)
	fixedFailed := base + ".failed"
	existing := []byte("existing-failed-owner")
	require.NoError(t, os.WriteFile(fixedFailed, existing, 0o640))
	finalizer := NewFinalizer(FinalizerOptions{
		RootDir:    root,
		Repository: &memoryFileRepository{err: errors.New("database unavailable")},
	})

	err := finalizer.Process(context.Background(), ready, false)

	require.Error(t, err)
	gotExisting, readErr := os.ReadFile(fixedFailed)
	require.NoError(t, readErr)
	require.Equal(t, existing, gotExisting)
	quarantines, globErr := filepath.Glob(base + "-processing-*.quarantine")
	require.NoError(t, globErr)
	require.Len(t, quarantines, 1)
}

func TestFinalizerRetriesThenQuarantinesIndexFailure(t *testing.T) {
	root := t.TempDir()
	ready := createFinalizerTestSpool(t, root, "req-retry")
	repo := &memoryFileRepository{err: errors.New("database unavailable")}
	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo, MaxRetries: 2})

	require.Error(t, finalizer.Process(context.Background(), ready, false))
	failed := strings.TrimSuffix(ready, ".ready") + ".failed"
	_, err := os.Stat(failed)
	require.NoError(t, err)
	require.Error(t, finalizer.Process(context.Background(), failed, false))
	quarantine := strings.TrimSuffix(ready, ".ready") + ".quarantine"
	_, err = os.Stat(quarantine)
	require.NoError(t, err)
}

func TestFinalizerDropsRecoveredSpoolOutsidePersistedModelAllowlist(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "recovered-not-allowed")
	require.NoError(t, err)
	metadata := `{"request_id":"recovered-not-allowed","created_at":"2026-08-14T12:00:00Z","identity":{},"route":{"protocol":"openai","endpoint":"/v1/chat/completions","requested_model":"claude-sonnet-4","is_stream":false},"capture_policy":{"model_allowlist":["gpt-4o"],"capture_upstream_requests":true,"capture_stream_events":true}}`
	require.NoError(t, writer.AppendString(spoolFrameMetadata, metadata))
	require.NoError(t, writer.AppendString(spoolFrameRawRequest, `{"model":"claude-sonnet-4"}`))
	completion, err := json.Marshal(RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: http.StatusOK})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, completion))
	ready, err := writer.Commit()
	require.NoError(t, err)
	repo := &memoryFileRepository{}

	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo})
	require.NoError(t, finalizer.Process(context.Background(), ready, false))

	require.Empty(t, repo.upserts)
	_, err = os.Stat(ready)
	require.ErrorIs(t, err, os.ErrNotExist)
	matches, err := filepath.Glob(filepath.Join(root, "openai", "*", "*", "*.json"))
	require.NoError(t, err)
	require.Empty(t, matches)
}

func TestFinalizerDropsRecoveredSpoolForPersistedExcludedUser(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "recovered-excluded-user")
	require.NoError(t, err)
	metadata := `{"request_id":"recovered-excluded-user","created_at":"2026-08-14T12:00:00Z","identity":{"user_id":42},"route":{"protocol":"openai","endpoint":"/v1/chat/completions","requested_model":"gpt-4o","is_stream":false},"capture_policy":{"model_allowlist":[],"excluded_user_ids":[42],"capture_upstream_requests":true,"capture_stream_events":true}}`
	require.NoError(t, writer.AppendString(spoolFrameMetadata, metadata))
	completion, err := json.Marshal(RuntimeV2{Complete: false, CompletionReason: "interrupted"})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, completion))
	ready, err := writer.Commit()
	require.NoError(t, err)
	repo := &memoryFileRepository{}

	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo})
	require.NoError(t, finalizer.Process(context.Background(), ready, false))

	require.Empty(t, repo.upserts)
	_, err = os.Stat(ready)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestFinalizerHonorsPersistedStreamEventCapturePolicy(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "stream-events-disabled")
	require.NoError(t, err)
	metadata := `{"request_id":"stream-events-disabled","created_at":"2026-08-14T12:00:00Z","identity":{},"route":{"protocol":"openai","endpoint":"/v1/responses","requested_model":"gpt-4o","is_stream":true},"capture_policy":{"model_allowlist":[],"capture_upstream_requests":true,"capture_stream_events":false}}`
	require.NoError(t, writer.AppendString(spoolFrameMetadata, metadata))
	require.NoError(t, writer.AppendString(spoolFrameResponseChunk, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n"))
	completion, err := json.Marshal(RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: http.StatusOK})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, completion))
	ready, err := writer.Commit()
	require.NoError(t, err)
	repo := &memoryFileRepository{}

	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo})
	require.NoError(t, finalizer.Process(context.Background(), ready, false))
	require.Len(t, repo.upserts, 1)
	body, err := os.ReadFile(filepath.Join(root, repo.upserts[0].FilePath))
	require.NoError(t, err)
	var record RecordV2
	require.NoError(t, json.Unmarshal(body, &record))
	require.Empty(t, record.Response.StreamEvents)
	require.Equal(t, FinalTextSourceStreamEvents, record.Response.FinalText.Source)
}

func TestFinalizerBuildsUpstreamPayloadsAndBackfillsSuccessfulModel(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "upstream-payload-modes")
	require.NoError(t, err)
	metadata := spoolMetadataRecord{
		MetadataV2: MetadataV2{RequestID: "upstream-payload-modes", CreatedAt: time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)},
		Route:      RouteV2{Protocol: ProtocolOpenAI, Endpoint: "/v1/chat/completions", RequestedModel: "public-alias", UpstreamModel: "stale-model"},
	}
	metadataPayload, err := json.Marshal(metadata)
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, metadataPayload))
	raw := `{"model":"gpt-5","instructions":"a deliberately long unchanged instruction value","input":"hello","stream":true}`
	require.NoError(t, writer.AppendString(spoolFrameRawRequest, raw))
	firstStart, err := json.Marshal(UpstreamAttemptV2{Attempt: 1, UpstreamModel: "model-a"})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameUpstreamAttemptStart, firstStart))
	require.NoError(t, writer.AppendString(spoolFrameUpstreamRequest, raw))
	firstResult, err := json.Marshal(UpstreamAttemptV2{Attempt: 1, UpstreamModel: "model-a", StatusCode: http.StatusTooManyRequests, Outcome: UpstreamOutcomeError})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameUpstreamAttemptResult, firstResult))
	secondStart, err := json.Marshal(UpstreamAttemptV2{Attempt: 2, UpstreamModel: "model-b"})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameUpstreamAttemptStart, secondStart))
	require.NoError(t, writer.AppendString(spoolFrameUpstreamRequest, `{"model":"gpt-5-mini","instructions":"a deliberately long unchanged instruction value","input":"hello","stream":true}`))
	secondResult, err := json.Marshal(UpstreamAttemptV2{Attempt: 2, UpstreamModel: "model-b", StatusCode: http.StatusOK, Outcome: UpstreamOutcomeSuccess})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameUpstreamAttemptResult, secondResult))
	completion, err := json.Marshal(RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: http.StatusOK})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, completion))
	ready, err := writer.Commit()
	require.NoError(t, err)
	repo := &memoryFileRepository{}

	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo})
	require.NoError(t, finalizer.Process(context.Background(), ready, false))
	require.Len(t, repo.upserts, 1)
	body, err := os.ReadFile(filepath.Join(root, repo.upserts[0].FilePath))
	require.NoError(t, err)
	var record RecordV2
	require.NoError(t, json.Unmarshal(body, &record))
	require.Len(t, record.Request.UpstreamAttempts, 2)
	require.Equal(t, UpstreamPayloadSameAsRaw, record.Request.UpstreamAttempts[0].RequestBody.Mode)
	require.Equal(t, UpstreamPayloadObjectDelta, record.Request.UpstreamAttempts[1].RequestBody.Mode)
	require.Equal(t, "model-b", record.Route.UpstreamModel)
	require.Equal(t, "model-b", repo.upserts[0].UpstreamModel)
}

func TestFinalizerOmitsRecoveredUpstreamBodyWhenCaptureWasDisabled(t *testing.T) {
	root := t.TempDir()
	writer, err := newSpoolWriter(root, "upstream-body-disabled")
	require.NoError(t, err)
	metadata := `{"request_id":"upstream-body-disabled","created_at":"2026-08-14T12:00:00Z","identity":{},"route":{"protocol":"openai","endpoint":"/v1/chat/completions","requested_model":"gpt-4o","is_stream":false},"capture_policy":{"model_allowlist":[],"capture_upstream_requests":false,"capture_stream_events":true}}`
	require.NoError(t, writer.AppendString(spoolFrameMetadata, metadata))
	start, err := json.Marshal(UpstreamAttemptV2{Attempt: 1, UpstreamModel: "gpt-4o"})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameUpstreamAttemptStart, start))
	require.NoError(t, writer.AppendString(spoolFrameUpstreamRequest, `{"secret":"must-not-publish"}`))
	completion, err := json.Marshal(RuntimeV2{Complete: false, CompletionReason: "interrupted"})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, completion))
	ready, err := writer.Commit()
	require.NoError(t, err)
	repo := &memoryFileRepository{}

	finalizer := NewFinalizer(FinalizerOptions{RootDir: root, Repository: repo})
	require.NoError(t, finalizer.Process(context.Background(), ready, false))
	body, err := os.ReadFile(filepath.Join(root, repo.upserts[0].FilePath))
	require.NoError(t, err)
	var record RecordV2
	require.NoError(t, json.Unmarshal(body, &record))
	require.Nil(t, record.Request.UpstreamAttempts[0].RequestBody)
}

func TestIndexFromRecordPrefersLastSuccessfulAttemptAccount(t *testing.T) {
	record := NewRecordV2(MetadataV2{RequestID: "selected-account", CreatedAt: time.Now().UTC()})
	record.Request.UpstreamAttempts = []UpstreamAttemptV2{
		{Attempt: 1, AccountID: 11, UpstreamModel: "model-success", Outcome: UpstreamOutcomeSuccess},
		{Attempt: 2, AccountID: 22, UpstreamModel: "model-error", Outcome: UpstreamOutcomeError},
	}

	index := indexFromRecord(record)

	require.NotNil(t, index.AccountID)
	require.Equal(t, int64(11), *index.AccountID)
}

func TestFinalPathSegmentAvoidsSanitizedCollisions(t *testing.T) {
	left := strings.Repeat("a", 90) + "-left"
	right := strings.Repeat("a", 90) + "-right"
	require.NotEqual(t, finalPathSegment(left), finalPathSegment(right))
	require.NotContains(t, finalPathSegment("../../escape"), "..")
}

func createFinalizerTestSpool(t *testing.T, root, requestID string) string {
	t.Helper()
	writer, err := newSpoolWriter(root, requestID)
	require.NoError(t, err)
	metadata, err := json.Marshal(MetadataV2{RequestID: requestID, CreatedAt: time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameMetadata, metadata))
	require.NoError(t, writer.AppendString(spoolFrameRequestedModel, "gpt-4o"))
	require.NoError(t, writer.AppendString(spoolFrameRawRequest, `{"model":"gpt-4o"}`))
	require.NoError(t, writer.AppendString(spoolFrameResponseChunk, `{"output_text":"hello"}`))
	completion, err := json.Marshal(RuntimeV2{Complete: true, CompletionReason: "success", StatusCode: 200})
	require.NoError(t, err)
	require.NoError(t, writer.Append(spoolFrameCompletion, completion))
	ready, err := writer.Commit()
	require.NoError(t, err)
	return ready
}

func requireFinalizerSpoolUnlocked(t *testing.T, path string) {
	t.Helper()
	probe, err := openSpoolFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	lock, busy, lockErr := tryLockSpoolFile(probe)
	require.NoError(t, lockErr)
	require.False(t, busy)
	require.NotNil(t, lock)
	require.NoError(t, lock.Unlock())
	require.NoError(t, probe.Close())
}

type memoryFileRepository struct {
	upserts       []FileIndex
	err           error
	singleUpserts int
	batchCalls    int
}

type retryDrainRepository struct {
	mu               sync.Mutex
	calls            int
	firstStarted     chan struct{}
	releaseFirst     chan struct{}
	secondContextErr chan error
}

type blockingDrainRepository struct {
	mu          sync.Mutex
	calls       int
	started     chan struct{}
	release     chan struct{}
	returned    chan struct{}
	releaseOnce sync.Once
}

type deadlineDrainRepository struct {
	started    chan struct{}
	contextErr chan error
}

func newDeadlineDrainRepository() *deadlineDrainRepository {
	return &deadlineDrainRepository{started: make(chan struct{}), contextErr: make(chan error, 1)}
}

func (r *deadlineDrainRepository) Upsert(context.Context, FileIndex) (int64, error) {
	return 0, errors.New("single request audit upsert is disabled")
}

func (r *deadlineDrainRepository) UpsertBatch(ctx context.Context, _ []FileIndex) error {
	close(r.started)
	<-ctx.Done()
	err := ctx.Err()
	r.contextErr <- err
	return err
}

func newBlockingDrainRepository() *blockingDrainRepository {
	return &blockingDrainRepository{
		started: make(chan struct{}), release: make(chan struct{}), returned: make(chan struct{}),
	}
}

func (r *blockingDrainRepository) Upsert(context.Context, FileIndex) (int64, error) {
	return 0, errors.New("single request audit upsert is disabled")
}

func (r *blockingDrainRepository) UpsertBatch(context.Context, []FileIndex) error {
	r.mu.Lock()
	r.calls++
	call := r.calls
	r.mu.Unlock()
	if call > 1 {
		return nil
	}
	close(r.started)
	<-r.release
	close(r.returned)
	return nil
}

func (r *blockingDrainRepository) Release() {
	r.releaseOnce.Do(func() { close(r.release) })
}

func newRetryDrainRepository() *retryDrainRepository {
	return &retryDrainRepository{
		firstStarted: make(chan struct{}), releaseFirst: make(chan struct{}), secondContextErr: make(chan error, 1),
	}
}

func (r *retryDrainRepository) Upsert(context.Context, FileIndex) (int64, error) {
	return 0, errors.New("single request audit upsert is disabled")
}

func (r *retryDrainRepository) UpsertBatch(ctx context.Context, _ []FileIndex) error {
	r.mu.Lock()
	r.calls++
	call := r.calls
	r.mu.Unlock()
	if call == 1 {
		close(r.firstStarted)
		<-r.releaseFirst
		return nil
	}
	err := ctx.Err()
	r.secondContextErr <- err
	return err
}

type failSecondLegacyRepository struct {
	calls int
}

func (r *failSecondLegacyRepository) Upsert(context.Context, FileIndex) (int64, error) {
	r.calls++
	if r.calls == 2 {
		return 0, errors.New("second legacy request audit upsert failed")
	}
	return int64(r.calls), nil
}

type observedContext struct {
	context.Context
	once     sync.Once
	observed chan struct{}
}

type blockingDoneContext struct {
	context.Context
	once     sync.Once
	observed chan struct{}
	release  chan struct{}
}

func (c *blockingDoneContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	<-c.release
	return c.Context.Done()
}

func (c *observedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func (r *memoryFileRepository) Upsert(_ context.Context, index FileIndex) (int64, error) {
	r.singleUpserts++
	r.upserts = append(r.upserts, index)
	return int64(len(r.upserts)), r.err
}

func (r *memoryFileRepository) UpsertBatch(_ context.Context, indexes []FileIndex) error {
	r.batchCalls++
	r.upserts = append(r.upserts, indexes...)
	return r.err
}

func TestIndexFromRecordPreservesStorageNodeID(t *testing.T) {
	record := NewRecordV2(MetadataV2{RequestID: "storage-node-index", StorageNodeID: "remote-storage-1", CreatedAt: time.Now().UTC()})
	index := indexFromRecord(record)
	require.Equal(t, "remote-storage-1", index.StorageNodeID)
}
