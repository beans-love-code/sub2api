package requestaudit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

type FinalizerOptions struct {
	RootDir        string
	Repository     IndexWriter
	MaxRecordBytes int
	MaxRetries     int
	Now            func() time.Time
	BatchSize      int
	FlushInterval  time.Duration
}

const (
	defaultFinalizerBatchSize     = 100
	defaultFinalizerFlushInterval = 200 * time.Millisecond
)

var errFinalizerCoordinatorStopped = errors.New("request audit finalizer coordinator cannot be restarted")

type Finalizer struct {
	rootDir                 string
	repository              IndexWriter
	maxRecordBytes          int
	maxRetries              int
	now                     func() time.Time
	mu                      sync.Mutex
	retries                 map[string]int
	batchSize               int
	flushInterval           time.Duration
	coordinatorMu           sync.Mutex
	coordinatorIn           chan finalizerBatchItem
	coordinatorStop         chan struct{}
	coordinatorDone         chan struct{}
	coordinatorAdmissions   sync.WaitGroup
	coordinatorAdmissionEnd chan struct{}
	coordinatorDrainCtx     context.Context
	coordinatorOnResult     func(string, error)
	coordinatorStarted      bool
	coordinatorStopping     bool
}

type finalizerClaim struct {
	path string
	file recoveryFile
	lock spoolFileLock
}

type preparedFinalization struct {
	claim     *finalizerClaim
	finalPath string
	index     FileIndex
}

type finalizerBatchItem struct {
	base     string
	prepared *preparedFinalization
}

type spoolMetadataRecord struct {
	MetadataV2
	Identity      IdentityV2          `json:"identity"`
	Route         RouteV2             `json:"route"`
	CapturePolicy *spoolCapturePolicy `json:"capture_policy,omitempty"`
}

const maxFinalizerControlFramePayload = int64(16 << 20)

type finalizerFacts struct {
	metadata   spoolMetadataRecord
	rawRequest []byte
	response   []byte
	attempts   []UpstreamAttemptV2
	upstream   [][]byte
	usage      UsageV2
	runtime    RuntimeV2
	completion bool
}

var claudeCodeLegacyMetadataUserIDPattern = regexp.MustCompile(`^user_([a-fA-F0-9]{64})_account_([a-fA-F0-9-]*)_session_([a-fA-F0-9-]{36})$`)

type claudeCodeMetadataUserIDJSON struct {
	DeviceID    string `json:"device_id"`
	AccountUUID string `json:"account_uuid"`
	SessionID   string `json:"session_id"`
}

func NewFinalizer(options FinalizerOptions) *Finalizer {
	root := strings.TrimSpace(options.RootDir)
	if absolute, err := filepath.Abs(root); err == nil {
		root = absolute
	}
	if options.MaxRecordBytes <= 0 {
		options.MaxRecordBytes = 64 << 20
	}
	if options.MaxRetries <= 0 {
		options.MaxRetries = 3
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.BatchSize <= 0 {
		options.BatchSize = defaultFinalizerBatchSize
	}
	if options.FlushInterval <= 0 {
		options.FlushInterval = defaultFinalizerFlushInterval
	}
	return &Finalizer{
		rootDir: root, repository: options.Repository, maxRecordBytes: options.MaxRecordBytes,
		maxRetries: options.MaxRetries, now: options.Now, retries: make(map[string]int),
		batchSize: options.BatchSize, flushInterval: options.FlushInterval,
	}
}

func (f *Finalizer) Process(ctx context.Context, path string, interrupted bool) error {
	prepared, err := f.Prepare(ctx, path, interrupted)
	if err != nil || prepared == nil {
		return err
	}
	if err := f.upsertBatch(ctx, []FileIndex{prepared.index}); err != nil {
		return f.failPrepared(prepared, fmt.Errorf("index request audit file %s: %w", prepared.finalPath, err))
	}
	return f.completePrepared(prepared)
}

func (f *Finalizer) Prepare(ctx context.Context, path string, interrupted bool) (*preparedFinalization, error) {
	if f == nil || f.repository == nil {
		return nil, errors.New("request audit finalizer is unavailable")
	}
	claim, err := f.claim(path, interrupted)
	if err != nil {
		return nil, err
	}
	processing := claim.path
	facts, err := f.loadFactsFromReader(claim.file, interrupted)
	if err != nil {
		return nil, f.rejectClaim(claim, true, err)
	}
	if !facts.captureAllowed() {
		return nil, errors.Join(f.drop(processing), closeSpoolFile(claim.file, claim.lock))
	}
	record, index, body, err := f.prepareRecord(facts)
	if err != nil {
		return nil, f.rejectClaim(claim, true, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, f.rejectClaim(claim, false, err)
	}
	finalPath, relativePath, err := f.writeFinal(record, body, processing)
	if err != nil {
		return nil, f.rejectClaim(claim, false, err)
	}
	index.FilePath = relativePath
	index.FileSize = int64(len(body))
	digest := sha256.Sum256(body)
	index.SHA256 = hex.EncodeToString(digest[:])
	return &preparedFinalization{claim: claim, finalPath: finalPath, index: index}, nil
}

func (f *Finalizer) rejectClaim(claim *finalizerClaim, corrupt bool, cause error) error {
	if claim == nil {
		return cause
	}
	return errors.Join(cause, f.moveAfterFailure(claim.path, corrupt), closeSpoolFile(claim.file, claim.lock))
}

func (f *Finalizer) completePrepared(prepared *preparedFinalization) error {
	if prepared == nil || prepared.claim == nil {
		return errors.New("request audit finalization is unavailable")
	}
	processing := prepared.claim.path
	var resultErr error
	if err := os.Remove(processing); err != nil && !errors.Is(err, os.ErrNotExist) {
		resultErr = fmt.Errorf("remove finalized request audit spool: %w", err)
	} else if err := syncDirectory(filepath.Dir(processing)); err != nil {
		resultErr = fmt.Errorf("sync removed finalized request audit spool: %w", err)
	} else {
		f.mu.Lock()
		delete(f.retries, spoolBase(processing))
		f.mu.Unlock()
	}
	return errors.Join(resultErr, closeSpoolFile(prepared.claim.file, prepared.claim.lock))
}

func (f *Finalizer) failPrepared(prepared *preparedFinalization, cause error) error {
	if prepared == nil || prepared.claim == nil {
		return cause
	}
	return errors.Join(cause, f.moveAfterFailure(prepared.claim.path, false), closeSpoolFile(prepared.claim.file, prepared.claim.lock))
}

func (f *Finalizer) upsertBatch(ctx context.Context, indexes []FileIndex) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	result := make(chan error, 1)
	go func() {
		result <- f.upsertBatchBlocking(ctx, indexes)
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-result:
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return err
	}
}

func (f *Finalizer) upsertBatchBlocking(ctx context.Context, indexes []FileIndex) error {
	if batchWriter, ok := f.repository.(BatchIndexWriter); ok {
		return batchWriter.UpsertBatch(ctx, indexes)
	}
	for _, index := range indexes {
		if _, err := f.repository.Upsert(ctx, index); err != nil {
			return err
		}
	}
	return nil
}

func (f *Finalizer) StartCoordinator(ctx context.Context, onResult func(string, error)) error {
	if f == nil || f.repository == nil {
		return errors.New("request audit finalizer is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.coordinatorMu.Lock()
	defer f.coordinatorMu.Unlock()
	if f.coordinatorStarted {
		if f.coordinatorStopping {
			return errFinalizerCoordinatorStopped
		}
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.batchSize <= 0 {
		f.batchSize = defaultFinalizerBatchSize
	}
	if f.flushInterval <= 0 {
		f.flushInterval = defaultFinalizerFlushInterval
	}
	if _, ok := f.repository.(BatchIndexWriter); !ok {
		f.batchSize = 1
	}
	f.coordinatorIn = make(chan finalizerBatchItem, f.batchSize)
	f.coordinatorStop = make(chan struct{}, 1)
	f.coordinatorDone = make(chan struct{})
	f.coordinatorAdmissionEnd = make(chan struct{})
	f.coordinatorDrainCtx = nil
	f.coordinatorOnResult = onResult
	f.coordinatorStarted = true
	f.coordinatorStopping = false
	go f.runCoordinator(ctx)
	return nil
}

func (f *Finalizer) Submit(ctx context.Context, base string, prepared *preparedFinalization) error {
	if prepared == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.coordinatorMu.Lock()
	started := f.coordinatorStarted && !f.coordinatorStopping
	input := f.coordinatorIn
	admissionEnd := f.coordinatorAdmissionEnd
	if started {
		f.coordinatorAdmissions.Add(1)
	}
	f.coordinatorMu.Unlock()
	if !started {
		return f.failPrepared(prepared, errors.New("request audit finalizer coordinator is unavailable"))
	}
	defer f.coordinatorAdmissions.Done()
	if err := ctx.Err(); err != nil {
		return f.failPrepared(prepared, err)
	}
	item := finalizerBatchItem{base: base, prepared: prepared}
	select {
	case input <- item:
		return nil
	default:
	}
	select {
	case input <- item:
		return nil
	case <-ctx.Done():
		return f.failPrepared(prepared, ctx.Err())
	case <-admissionEnd:
		if err := ctx.Err(); err != nil {
			return f.failPrepared(prepared, err)
		}
		select {
		case input <- item:
			return nil
		default:
		}
		return f.failPrepared(prepared, errors.New("request audit finalizer coordinator is stopping"))
	}
}

func (f *Finalizer) StopCoordinator(ctx context.Context) error {
	if f == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.coordinatorMu.Lock()
	if !f.coordinatorStarted {
		f.coordinatorMu.Unlock()
		return nil
	}
	if f.coordinatorStopping {
		done := f.coordinatorDone
		f.coordinatorMu.Unlock()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.coordinatorDrainCtx = ctx
	f.coordinatorStopping = true
	stop := f.coordinatorStop
	close(f.coordinatorAdmissionEnd)
	f.coordinatorMu.Unlock()
	go func() {
		f.coordinatorAdmissions.Wait()
		stop <- struct{}{}
	}()
	select {
	case <-f.coordinatorDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *Finalizer) drainContext() context.Context {
	f.coordinatorMu.Lock()
	defer f.coordinatorMu.Unlock()
	return f.coordinatorDrainCtx
}

func (f *Finalizer) runCoordinator(ctx context.Context) {
	defer close(f.coordinatorDone)
	pending := make([]finalizerBatchItem, 0, f.batchSize)
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	var timerC <-chan time.Time
	runDone := ctx.Done()
	stopTimer := func() {
		if timerC == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerC = nil
	}
	flush := func(flushCtx context.Context) {
		if len(pending) == 0 {
			return
		}
		batch := pending
		pending = make([]finalizerBatchItem, 0, f.batchSize)
		stopTimer()
		f.flushBatch(flushCtx, batch)
	}
	for {
		select {
		case item := <-f.coordinatorIn:
			pending = append(pending, item)
			if ctx.Err() != nil {
				runDone = nil
				stopTimer()
				continue
			}
			if len(pending) == 1 && runDone != nil {
				timer.Reset(f.flushInterval)
				timerC = timer.C
			}
			if len(pending) >= f.batchSize && runDone != nil {
				flush(ctx)
			}
		case <-timerC:
			timerC = nil
			if ctx.Err() == nil && runDone != nil {
				flush(ctx)
			} else {
				runDone = nil
			}
		case <-runDone:
			runDone = nil
			stopTimer()
		case <-f.coordinatorStop:
			stopTimer()
			drainCtx := f.drainContext()
			for {
				select {
				case item := <-f.coordinatorIn:
					pending = append(pending, item)
				default:
					flush(drainCtx)
					return
				}
			}
		}
	}
}

func (f *Finalizer) flushBatch(ctx context.Context, batch []finalizerBatchItem) {
	if _, ok := f.repository.(BatchIndexWriter); !ok && len(batch) > 1 {
		for _, item := range batch {
			f.flushBatch(ctx, []finalizerBatchItem{item})
		}
		return
	}
	indexes := make([]FileIndex, 0, len(batch))
	seen := make(map[string]struct{}, len(batch))
	for index := len(batch) - 1; index >= 0; index-- {
		filePath := batch[index].prepared.index.FilePath
		if _, exists := seen[filePath]; exists {
			continue
		}
		seen[filePath] = struct{}{}
		indexes = append(indexes, batch[index].prepared.index)
	}
	for left, right := 0, len(indexes)-1; left < right; left, right = left+1, right-1 {
		indexes[left], indexes[right] = indexes[right], indexes[left]
	}
	batchErr := f.upsertBatch(ctx, indexes)
	for _, item := range batch {
		var resultErr error
		if batchErr != nil {
			resultErr = f.failPrepared(item.prepared, fmt.Errorf("index request audit file %s: %w", item.prepared.finalPath, batchErr))
		} else {
			resultErr = f.completePrepared(item.prepared)
		}
		if f.coordinatorOnResult != nil {
			f.coordinatorOnResult(item.base, resultErr)
		}
	}
}

func (f *Finalizer) drop(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove filtered request audit spool: %w", err)
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return fmt.Errorf("sync removed filtered request audit spool: %w", err)
	}
	f.mu.Lock()
	delete(f.retries, spoolBase(path))
	f.mu.Unlock()
	return nil
}

func (f *Finalizer) claim(path string, interrupted bool) (*finalizerClaim, error) {
	if err := ensurePathWithin(filepath.Join(f.rootDir, ".spool"), path); err != nil {
		return nil, err
	}
	extension := filepath.Ext(path)
	if extension == ".open" && !interrupted {
		return nil, errors.New("active request audit spool cannot be finalized")
	}
	if extension != ".ready" && extension != ".failed" && extension != ".open" && extension != ".processing" {
		return nil, fmt.Errorf("unsupported request audit spool state %q", extension)
	}
	file, err := openRecoveryFile(path, os.O_RDWR, 0)
	if err != nil {
		// The remote producer can move a spool after it was queued locally.
		if errors.Is(err, os.ErrNotExist) {
			if markerErr := checkSpoolOffloadMarker(path, nil, nil); markerErr != nil {
				return nil, markerErr
			}
		}
		return nil, fmt.Errorf("open request audit spool for finalizing: %w", err)
	}
	lock, busy, lockErr := tryLockSpoolFile(file)
	if busy {
		return nil, errors.Join(errSpoolLockBusy, closeSpoolFile(file, lock))
	}
	if lockErr != nil {
		return nil, errors.Join(fmt.Errorf("lock request audit spool for finalizing: %w", lockErr), closeSpoolFile(file, lock))
	}
	fileInfo, err := file.Stat()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("stat locked request audit spool for finalizing: %w", err), closeSpoolFile(file, lock))
	}
	pathInfo, err := os.Lstat(path)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("restat request audit spool for finalizing: %w", err), closeSpoolFile(file, lock))
	}
	if !os.SameFile(fileInfo, pathInfo) {
		return nil, errors.Join(errors.New("request audit spool changed while finalizing"), closeSpoolFile(file, lock))
	}
	// Check inside the inode lock, before moving the spool into .processing.
	if err := checkSpoolOffloadMarker(path, file, fileInfo); err != nil {
		if closeErr := closeSpoolFile(file, lock); closeErr != nil {
			return nil, fmt.Errorf("release request audit spool after offload check: %w", closeErr)
		}
		return nil, err
	}
	if extension == ".processing" {
		return &finalizerClaim{path: path, file: file, lock: lock}, nil
	}
	processing := strings.TrimSuffix(path, extension) + ".processing"
	if err := renameSpoolNoReplace(path, processing); err != nil {
		return nil, errors.Join(fmt.Errorf("claim request audit spool: %w", err), closeSpoolFile(file, lock))
	}
	if err := syncDirectory(filepath.Dir(processing)); err != nil {
		return nil, errors.Join(fmt.Errorf("sync claimed request audit spool: %w", err), closeSpoolFile(file, lock))
	}
	return &finalizerClaim{path: processing, file: file, lock: lock}, nil
}

func (f *Finalizer) loadFacts(path string, interrupted bool) (finalizerFacts, error) {
	file, err := os.Open(path)
	if err != nil {
		return finalizerFacts{}, err
	}
	defer file.Close()
	return f.loadFactsFromReader(file, interrupted)
}

func (f *Finalizer) loadFactsFromReader(reader io.ReadSeeker, interrupted bool) (finalizerFacts, error) {
	var facts finalizerFacts
	var streamStatus spoolStreamStatusRecord
	streamStatusSet := false
	var capturedBytes int
	_, err := scanSpoolFrames(reader, func(frame spoolFrame) error {
		switch frame.Type {
		case spoolFrameRawRequest, spoolFrameUpstreamRequest, spoolFrameResponseChunk:
			capturedBytes += len(frame.Payload)
			if capturedBytes > f.maxRecordBytes {
				return fmt.Errorf("request audit captured payload exceeds %d bytes", f.maxRecordBytes)
			}
		}
		switch frame.Type {
		case spoolFrameMetadata:
			if err := json.Unmarshal(frame.Payload, &facts.metadata); err != nil {
				return fmt.Errorf("decode request audit metadata: %w", err)
			}
		case spoolFrameRawRequest:
			facts.rawRequest = append(facts.rawRequest, frame.Payload...)
		case spoolFrameRequestedModel:
			facts.metadata.Route.RequestedModel = string(frame.Payload)
		case spoolFrameSession:
			facts.metadata.SessionID = string(frame.Payload)
		case spoolFrameUpstreamAttemptStart:
			var attempt UpstreamAttemptV2
			if err := json.Unmarshal(frame.Payload, &attempt); err != nil {
				return fmt.Errorf("decode upstream attempt: %w", err)
			}
			facts.attempts = append(facts.attempts, attempt)
			facts.upstream = append(facts.upstream, nil)
		case spoolFrameUpstreamRequest:
			if len(facts.attempts) == 0 {
				facts.attempts = append(facts.attempts, UpstreamAttemptV2{Attempt: 1})
				facts.upstream = append(facts.upstream, nil)
			}
			last := len(facts.upstream) - 1
			facts.upstream[last] = append(facts.upstream[last], frame.Payload...)
		case spoolFrameUpstreamAttemptResult:
			var result UpstreamAttemptV2
			if err := json.Unmarshal(frame.Payload, &result); err != nil {
				return fmt.Errorf("decode upstream result: %w", err)
			}
			mergeAttemptResult(&facts.attempts, result)
		case spoolFrameResponseChunk:
			facts.response = append(facts.response, frame.Payload...)
		case spoolFrameUsage:
			if err := json.Unmarshal(frame.Payload, &facts.usage); err != nil {
				return fmt.Errorf("decode request audit usage: %w", err)
			}
		case spoolFrameStreamStatus:
			var status spoolStreamStatusRecord
			if err := json.Unmarshal(frame.Payload, &status); err != nil {
				return fmt.Errorf("decode request audit stream status: %w", err)
			}
			if status.Attempt < 0 {
				status.Attempt = 0
			}
			if !streamStatusSet || status.Attempt > streamStatus.Attempt {
				streamStatus = status
				streamStatusSet = true
			}
		case spoolFrameCompletion:
			if err := json.Unmarshal(frame.Payload, &facts.runtime); err != nil {
				return fmt.Errorf("decode request audit completion: %w", err)
			}
			facts.completion = true
		case spoolFrameDiscard:
			return errors.New("discarded request audit spool cannot be finalized")
		default:
			return fmt.Errorf("unsupported request audit spool frame %d", frame.Type)
		}
		return nil
	}, spoolPayloadLimits{
		captured: int64(f.maxRecordBytes),
		control:  maxFinalizerControlFramePayload,
	})
	if err != nil {
		return finalizerFacts{}, err
	}
	facts.metadata.MetadataV2 = deriveAuditAssociations(facts.metadata.MetadataV2, facts.rawRequest)
	mergeRuntime(&facts.runtime, streamStatus.RuntimeV2)
	applyStreamEndReason(&facts.runtime, StreamEndReason(facts.runtime.StreamEndReason))
	if facts.metadata.RequestID == "" {
		return finalizerFacts{}, errors.New("request audit metadata is missing request ID")
	}
	if !facts.completion {
		if !interrupted {
			return finalizerFacts{}, errors.New("request audit completion frame is missing")
		}
		facts.runtime.Complete = false
		facts.runtime.Interrupted = true
		facts.runtime.CompletionReason = "interrupted"
	}
	return facts, nil
}

func (f *Finalizer) prepareRecord(facts finalizerFacts) (RecordV2, FileIndex, []byte, error) {
	payloadLimit := f.maxRecordBytes
	for {
		record, body, err := f.buildRecord(facts, payloadLimit, payloadLimit < f.maxRecordBytes)
		if err != nil {
			return RecordV2{}, FileIndex{}, nil, err
		}
		if len(body) <= f.maxRecordBytes {
			return record, indexFromRecord(record), body, nil
		}
		if payloadLimit > 1 {
			payloadLimit /= 2
			if payloadLimit < 1 {
				payloadLimit = 1
			}
			continue
		}
		body, err = compactRecordToLimit(&record, f.maxRecordBytes)
		if err != nil {
			return RecordV2{}, FileIndex{}, nil, err
		}
		return record, indexFromRecord(record), body, nil
	}
}

func (f *Finalizer) buildRecord(facts finalizerFacts, payloadLimit int, forceTruncated bool) (RecordV2, []byte, error) {
	metadata := facts.metadata.MetadataV2
	if metadata.CreatedAt.IsZero() {
		metadata.CreatedAt = f.now().UTC()
	}
	record := NewRecordV2(metadata)
	record.Identity = facts.metadata.Identity
	record.Route = facts.metadata.Route
	record.Request.UpstreamAttempts = facts.attempts
	if facts.metadata.CapturePolicy.capturesUpstreamRequests() {
		for i := range record.Request.UpstreamAttempts {
			if i >= len(facts.upstream) || len(facts.upstream[i]) == 0 {
				continue
			}
			payload, err := BuildUpstreamPayload(facts.rawRequest, facts.upstream[i], payloadLimit)
			if err != nil {
				return RecordV2{}, nil, fmt.Errorf("build upstream request payload: %w", err)
			}
			record.Request.UpstreamAttempts[i].RequestBody = &payload
		}
	}
	if selectedModel := selectedUpstreamModel(record.Request.UpstreamAttempts); selectedModel != "" {
		record.Route.UpstreamModel = selectedModel
	}
	if len(facts.rawRequest) > 0 {
		payload := EncodePayload(facts.rawRequest, payloadLimit)
		record.Request.Raw = &payload
	}
	if len(facts.response) > 0 {
		payload := EncodePayload(facts.response, payloadLimit)
		record.Response.Raw = &payload
		var streamEvents []SSEEventV2
		if record.Route.IsStream {
			streamEvents = ParseSSEEvents(facts.response, payloadLimit)
			if facts.metadata.CapturePolicy.capturesStreamEvents() {
				record.Response.StreamEvents = streamEvents
			}
		}
		text, source := DeriveFinalText(record.Response.Raw, streamEvents)
		if text != "" {
			record.Response.FinalText = FinalTextV2{Mode: FinalTextDerived, Source: source}
		}
	}
	record.Usage = facts.usage
	record.Runtime = facts.runtime
	if forceTruncated || record.Runtime.Truncated || payloadTruncated(record.Request.Raw) || payloadTruncated(record.Response.Raw) {
		record.Runtime.Truncated = true
		if record.Runtime.TruncationReason == "" {
			record.Runtime.TruncationReason = TruncationReasonSizeLimit
		}
	}
	body, err := json.Marshal(record)
	if err != nil {
		return RecordV2{}, nil, err
	}
	return record, body, nil
}

func deriveAuditAssociations(metadata MetadataV2, rawRequest []byte) MetadataV2 {
	metadata.SessionID = normalizeAuditIdentifier(metadata.SessionID)
	if metadata.SessionID == "" {
		metadata.SessionSource = ""
	} else {
		metadata.SessionSource = strings.TrimSpace(metadata.SessionSource)
	}
	metadata.PromptCacheKey = normalizeAuditIdentifier(metadata.PromptCacheKey)
	metadata.PreviousResponseID = normalizeAuditIdentifier(metadata.PreviousResponseID)

	var body map[string]json.RawMessage
	if len(rawRequest) == 0 || json.Unmarshal(rawRequest, &body) != nil {
		return metadata
	}
	if metadata.PromptCacheKey == "" {
		metadata.PromptCacheKey = auditStringFromRaw(body["prompt_cache_key"])
	}
	if metadata.PreviousResponseID == "" {
		metadata.PreviousResponseID = auditStringFromRaw(body["previous_response_id"])
	}
	if metadata.SessionID != "" {
		return metadata
	}

	for _, candidate := range []struct {
		key    string
		source string
	}{
		{key: "session_id", source: "body:session_id"},
		{key: "conversation_id", source: "body:conversation_id"},
		{key: "thread_id", source: "body:thread_id"},
	} {
		if value := auditStringFromRaw(body[candidate.key]); value != "" {
			metadata.SessionID = value
			metadata.SessionSource = candidate.source
			return metadata
		}
	}

	var nested map[string]json.RawMessage
	if raw := body["metadata"]; len(raw) > 0 && json.Unmarshal(raw, &nested) == nil {
		for _, candidate := range []struct {
			key    string
			source string
		}{
			{key: "session_id", source: "body:metadata.session_id"},
			{key: "conversation_id", source: "body:metadata.conversation_id"},
			{key: "thread_id", source: "body:metadata.thread_id"},
		} {
			if value := auditStringFromRaw(nested[candidate.key]); value != "" {
				metadata.SessionID = value
				metadata.SessionSource = candidate.source
				return metadata
			}
		}
		if sessionID := parseClaudeCodeMetadataSessionID(rawStringFromAuditValue(nested["user_id"])); sessionID != "" {
			metadata.SessionID = sessionID
			metadata.SessionSource = "body:metadata.user_id"
			return metadata
		}
	}
	if metadata.PromptCacheKey != "" {
		metadata.SessionID = metadata.PromptCacheKey
		metadata.SessionSource = "body:prompt_cache_key"
	}
	return metadata
}

func auditStringFromRaw(raw json.RawMessage) string {
	return normalizeAuditIdentifier(rawStringFromAuditValue(raw))
}

func rawStringFromAuditValue(raw json.RawMessage) string {
	if len(raw) == 0 || !utf8.Valid(raw) {
		return ""
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return ""
	}
	return value
}

func parseClaudeCodeMetadataSessionID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || !utf8.ValidString(raw) || strings.ContainsRune(raw, utf8.RuneError) {
		return ""
	}
	if raw[0] == '{' {
		var value claudeCodeMetadataUserIDJSON
		if err := json.Unmarshal([]byte(raw), &value); err != nil || value.DeviceID == "" || value.SessionID == "" {
			return ""
		}
		if strings.ContainsRune(value.DeviceID, utf8.RuneError) ||
			strings.ContainsRune(value.AccountUUID, utf8.RuneError) ||
			strings.ContainsRune(value.SessionID, utf8.RuneError) {
			return ""
		}
		return normalizeAuditIdentifier(value.SessionID)
	}
	matches := claudeCodeLegacyMetadataUserIDPattern.FindStringSubmatch(raw)
	if matches == nil {
		return ""
	}
	return normalizeAuditIdentifier(matches[3])
}

func compactRecordToLimit(record *RecordV2, maxBytes int) ([]byte, error) {
	if record == nil || maxBytes <= 0 {
		return nil, errors.New("invalid request audit record size limit")
	}
	record.Runtime.Truncated = true
	record.Runtime.TruncationReason = TruncationReasonSizeLimit
	record.Response.StreamEvents = nil
	record.Response.FinalText = FinalTextV2{}
	for i := range record.Request.UpstreamAttempts {
		record.Request.UpstreamAttempts[i].RequestBody = nil
	}
	body, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	for len(body) > maxBytes && len(record.Request.UpstreamAttempts) > 1 {
		record.Request.UpstreamAttempts = record.Request.UpstreamAttempts[1:]
		body, err = json.Marshal(record)
		if err != nil {
			return nil, err
		}
	}
	for _, stringLimit := range []int{4096, 1024, 256, 64, 32, 16} {
		truncateRecordStrings(record, stringLimit)
		body, err = json.Marshal(record)
		if err != nil {
			return nil, err
		}
		if len(body) <= maxBytes {
			return body, nil
		}
	}
	return nil, fmt.Errorf("request audit metadata exceeds %d bytes", maxBytes)
}

func truncateRecordStrings(record *RecordV2, maxBytes int) {
	if record == nil || maxBytes < 0 {
		return
	}
	record.RequestID = truncateIdentifier(record.RequestID, maxBytes)
	record.NodeID = truncateIdentifier(record.NodeID, maxBytes)
	record.NodeName = truncateUTF8(record.NodeName, maxBytes)
	record.NodeIP = truncateUTF8(record.NodeIP, maxBytes)
	record.Route.Protocol = truncateUTF8(record.Route.Protocol, maxBytes)
	record.Route.Endpoint = truncateUTF8(record.Route.Endpoint, maxBytes)
	record.Route.RequestedModel = truncateUTF8(record.Route.RequestedModel, maxBytes)
	record.Route.UpstreamModel = truncateUTF8(record.Route.UpstreamModel, maxBytes)
	record.Runtime.CompletionReason = truncateUTF8(record.Runtime.CompletionReason, maxBytes)
	record.Runtime.InterruptionReason = truncateUTF8(record.Runtime.InterruptionReason, maxBytes)
	for i := range record.Request.UpstreamAttempts {
		attempt := &record.Request.UpstreamAttempts[i]
		attempt.UpstreamModel = truncateUTF8(attempt.UpstreamModel, maxBytes)
		attempt.UpstreamRequestID = truncateUTF8(attempt.UpstreamRequestID, maxBytes)
		attempt.Outcome = truncateUTF8(attempt.Outcome, maxBytes)
		attempt.ErrorCategory = truncateUTF8(attempt.ErrorCategory, maxBytes)
	}
}

func truncateIdentifier(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	if maxBytes <= 0 {
		return ""
	}
	digest := sha256.Sum256([]byte(value))
	suffix := "-" + hex.EncodeToString(digest[:8])
	if maxBytes <= len(suffix) {
		return suffix[1 : maxBytes+1]
	}
	return truncateUTF8(value, maxBytes-len(suffix)) + suffix
}

func truncateUTF8(value string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(value) <= maxBytes {
		return value
	}
	value = value[:maxBytes]
	for len(value) > 0 && !utf8.ValidString(value) {
		value = value[:len(value)-1]
	}
	return value
}

func selectedUpstreamModel(attempts []UpstreamAttemptV2) string {
	attempt, ok := selectedUpstreamAttempt(attempts)
	if !ok {
		return ""
	}
	return strings.TrimSpace(attempt.UpstreamModel)
}

func selectedUpstreamAttempt(attempts []UpstreamAttemptV2) (UpstreamAttemptV2, bool) {
	for i := len(attempts) - 1; i >= 0; i-- {
		if attempts[i].Outcome == UpstreamOutcomeSuccess {
			return attempts[i], true
		}
	}
	if len(attempts) == 0 {
		return UpstreamAttemptV2{}, false
	}
	return attempts[len(attempts)-1], true
}

func (facts finalizerFacts) captureAllowed() bool {
	policy := facts.metadata.CapturePolicy
	if policy == nil {
		return true
	}
	if policy.excludesUser(facts.metadata.Identity.UserID) {
		return false
	}
	models := []string{facts.metadata.Route.RequestedModel, facts.metadata.Route.UpstreamModel}
	for _, attempt := range facts.attempts {
		models = append(models, attempt.UpstreamModel)
	}
	return policy.allowsModel(models...)
}

func (f *Finalizer) writeFinal(record RecordV2, body []byte, spoolPath string) (string, string, error) {
	protocol := finalPathSegment(record.Route.Protocol)
	model := finalPathSegment(record.Route.RequestedModel)
	date := record.CreatedAt.UTC().Format("2006-01-02")
	directory := f.rootDir
	if strings.TrimSpace(record.NodeID) != "" {
		directory = filepath.Join(directory, finalPathSegment(record.NodeID))
	}
	directory = filepath.Join(directory, protocol, model, date)
	if err := spoolEnsurePrivateDir(f.rootDir, directory); err != nil {
		return "", "", err
	}
	target := filepath.Join(directory, finalRecordFileName(record.RequestID, spoolPath))
	if err := ensurePathWithin(f.rootDir, target); err != nil {
		return "", "", err
	}
	temp, err := os.CreateTemp(directory, ".audit-*.tmp")
	if err != nil {
		return "", "", err
	}
	tempPath := temp.Name()
	removeTemp := true
	defer func() {
		_ = temp.Close()
		if removeTemp {
			_ = os.Remove(tempPath)
		}
	}()
	if err := temp.Chmod(0o640); err != nil {
		return "", "", err
	}
	if _, err := temp.Write(body); err != nil {
		return "", "", err
	}
	if err := temp.Sync(); err != nil {
		return "", "", err
	}
	if err := temp.Close(); err != nil {
		return "", "", err
	}
	if err := os.Rename(tempPath, target); err != nil {
		return "", "", err
	}
	removeTemp = false
	if err := syncDirectory(directory); err != nil {
		return "", "", err
	}
	relative, err := filepath.Rel(f.rootDir, target)
	if err != nil {
		return "", "", err
	}
	return target, filepath.ToSlash(relative), nil
}

func finalRecordFileName(requestID, spoolPath string) string {
	spoolIdentity := filepath.Base(spoolBase(spoolPath))
	digest := sha256.Sum256([]byte(spoolIdentity))
	return finalPathSegment(requestID) + "-" + hex.EncodeToString(digest[:8]) + ".json"
}

func finalPathSegment(value string) string {
	trimmed := strings.TrimSpace(value)
	base := spoolSafeBase(trimmed)
	if trimmed == "" {
		return base
	}
	if base == trimmed && len(trimmed) <= 80 {
		return base
	}
	digest := sha256.Sum256([]byte(trimmed))
	return strings.Trim(base, "_-") + "-" + hex.EncodeToString(digest[:4])
}

func (f *Finalizer) moveAfterFailure(path string, corrupt bool) error {
	state := ".failed"
	if corrupt {
		state = ".quarantine"
	} else {
		base := spoolBase(path)
		f.mu.Lock()
		f.retries[base]++
		if f.retries[base] >= f.maxRetries {
			state = ".quarantine"
		}
		f.mu.Unlock()
	}
	target := strings.TrimSuffix(path, filepath.Ext(path)) + state
	if err := renameSpoolNoReplace(path, target); errors.Is(err, fs.ErrExist) {
		var uniqueErr error
		target, uniqueErr = moveSpoolToUniqueQuarantine(path, renameSpoolNoReplace, spoolRandomSuffix)
		if uniqueErr != nil {
			return uniqueErr
		}
	} else if err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(target))
}

func spoolBase(path string) string { return strings.TrimSuffix(path, filepath.Ext(path)) }

func ensurePathWithin(root, path string) error {
	absoluteRoot, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	absolutePath, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	relative, err := filepath.Rel(absoluteRoot, absolutePath)
	if err != nil {
		return err
	}
	if relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return errors.New("request audit path escapes root directory")
	}
	return nil
}

func mergeAttemptResult(attempts *[]UpstreamAttemptV2, result UpstreamAttemptV2) {
	if len(*attempts) == 0 {
		*attempts = append(*attempts, result)
		return
	}
	current := &(*attempts)[len(*attempts)-1]
	if result.Attempt != 0 {
		current.Attempt = result.Attempt
	}
	if result.AccountID != 0 {
		current.AccountID = result.AccountID
	}
	if result.UpstreamModel != "" {
		current.UpstreamModel = result.UpstreamModel
	}
	if result.FinishedAt != nil {
		current.FinishedAt = result.FinishedAt
	}
	if result.StatusCode != 0 {
		current.StatusCode = result.StatusCode
	}
	if result.UpstreamRequestID != "" {
		current.UpstreamRequestID = result.UpstreamRequestID
	}
	if result.Outcome != "" {
		current.Outcome = result.Outcome
	}
	if result.ErrorCategory != "" {
		current.ErrorCategory = result.ErrorCategory
	}
}

func mergeRuntime(target *RuntimeV2, update RuntimeV2) {
	if update.StreamEndReason != "" {
		target.StreamEndReason = update.StreamEndReason
	}
	if update.StreamEndError != "" {
		target.StreamEndError = update.StreamEndError
	}
	if update.StreamSoftErrors != 0 {
		target.StreamSoftErrors = update.StreamSoftErrors
	}
}

func payloadTruncated(payload *EncodedPayloadV2) bool { return payload != nil && payload.Truncated }

func indexFromRecord(record RecordV2) FileIndex {
	index := FileIndex{
		RequestID: record.RequestID, SessionID: record.SessionID, SessionSource: record.SessionSource, UserID: record.Identity.UserID,
		APIKeyID: record.Identity.APIKeyID, Protocol: record.Route.Protocol, Endpoint: record.Route.Endpoint,
		RequestedModel: record.Route.RequestedModel, UpstreamModel: record.Route.UpstreamModel,
		IsStream: record.Route.IsStream, StatusCode: record.Runtime.StatusCode, Complete: record.Runtime.Complete,
		CompletionReason: record.Runtime.CompletionReason, SchemaVersion: record.SchemaVersion,
		CreatedAt: record.CreatedAt, StorageNodeID: record.StorageNodeID, StorageVolumeID: record.StorageVolumeID,
		NodeID: record.NodeID, NodeName: record.NodeName, NodeIP: record.NodeIP,
	}
	if record.Identity.GroupID != 0 {
		value := record.Identity.GroupID
		index.GroupID = &value
	}
	if attempt, ok := selectedUpstreamAttempt(record.Request.UpstreamAttempts); ok && attempt.AccountID != 0 {
		value := attempt.AccountID
		index.AccountID = &value
	}
	return index
}
