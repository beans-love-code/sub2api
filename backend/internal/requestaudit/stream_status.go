package requestaudit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"strings"
	"sync"
)

type StreamEndReason string

const (
	StreamEndReasonCompleted        StreamEndReason = "completed"
	StreamEndReasonClientDisconnect StreamEndReason = "client_disconnect"
	StreamEndReasonTimeout          StreamEndReason = "timeout"
	StreamEndReasonUpstreamError    StreamEndReason = "upstream_error"
	StreamEndReasonClosedBeforeEOF  StreamEndReason = "closed_before_eof"
)

func stableStreamEndReason(reason StreamEndReason) StreamEndReason {
	switch reason {
	case StreamEndReasonCompleted,
		StreamEndReasonClientDisconnect,
		StreamEndReasonTimeout,
		StreamEndReasonUpstreamError,
		StreamEndReasonClosedBeforeEOF:
		return reason
	default:
		return StreamEndReasonUpstreamError
	}
}

func applyStreamEndReason(runtime *RuntimeV2, reason StreamEndReason) {
	if runtime == nil {
		return
	}
	runtime.StreamEndError = ""
	runtime.StreamEndReason = ""
	if reason == "" {
		return
	}
	reason = stableStreamEndReason(reason)
	runtime.StreamEndReason = string(reason)
	if reason == StreamEndReasonCompleted {
		return
	}
	runtime.Complete = false
	runtime.Interrupted = true
	runtime.CompletionReason = "interrupted"
	runtime.InterruptionReason = string(reason)
}

type spoolStreamStatusRecord struct {
	Attempt int `json:"attempt,omitempty"`
	RuntimeV2
}

// SetStreamStatus stores a single stable terminal category. It deliberately
// accepts no error value so upstream messages and credentials cannot enter the
// durable audit record through stream failures.
func (r *Recorder) SetStreamStatus(reason StreamEndReason) error {
	return r.setStreamStatusForAttempt(0, reason)
}

func (r *Recorder) setStreamStatusForAttempt(attempt int, reason StreamEndReason) error {
	if r == nil {
		return nil
	}
	reason = stableStreamEndReason(reason)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finalized {
		return errRecorderFinalized
	}
	if r.discarded {
		return errRecorderDiscarded
	}
	if attempt < 0 {
		attempt = 0
	}
	if r.captureSuppressed || attempt < r.streamEndAttempt || (attempt == r.streamEndAttempt && r.streamEndReason != "") {
		return nil
	}
	payload, err := json.Marshal(spoolStreamStatusRecord{
		Attempt: attempt, RuntimeV2: RuntimeV2{StreamEndReason: string(reason)},
	})
	if err != nil {
		return err
	}
	if err := r.appendLocked(spoolFrameStreamStatus, payload, false); err != nil {
		return err
	}
	r.streamEndAttempt = attempt
	r.streamEndReason = reason
	return nil
}

// WrapUpstreamResponseBody observes the terminal state of audited streaming
// responses without changing the bytes or errors returned to the caller.
func WrapUpstreamResponseBody(ctx context.Context, body io.ReadCloser) io.ReadCloser {
	return WrapUpstreamResponseBodyForAttempt(ctx, body, 0)
}

func WrapUpstreamResponseBodyForAttempt(ctx context.Context, body io.ReadCloser, attempt int) io.ReadCloser {
	return WrapUpstreamResponseBodyForAttemptContentType(ctx, body, attempt, "")
}

func WrapUpstreamResponseBodyForAttemptContentType(ctx context.Context, body io.ReadCloser, attempt int, contentType string) io.ReadCloser {
	if body == nil {
		return nil
	}
	recorder := FromRequestContext(ctx)
	if recorder == nil || !recorder.MetadataSnapshot().Route.IsStream {
		return body
	}
	return &streamStatusReadCloser{
		ReadCloser: body,
		ctx:        ctx,
		recorder:   recorder,
		attempt:    attempt,
		requireSSE: isEventStreamContentType(contentType),
	}
}

type sseTerminalState uint8

const (
	sseTerminalMissing sseTerminalState = iota
	sseTerminalSuccess
	sseTerminalFailure
)

type streamStatusReadCloser struct {
	io.ReadCloser
	ctx          context.Context
	recorder     *Recorder
	attempt      int
	once         sync.Once
	statusMu     sync.Mutex
	requireSSE   bool
	terminal     sseTerminalState
	sseLine      []byte
	sseData      []byte
	sseEvent     string
	lineOverflow bool
	dataOverflow bool
}

func (r *streamStatusReadCloser) Read(payload []byte) (int, error) {
	n, err := r.ReadCloser.Read(payload)
	if n > 0 && r.requireSSE {
		r.observeSSETerminal(payload[:n])
	}
	if err != nil {
		r.once.Do(func() {
			_ = r.recorder.setStreamStatusForAttempt(r.attempt, r.classifyReadEnd(err))
		})
	}
	return n, err
}

func (r *streamStatusReadCloser) classifyReadEnd(readErr error) StreamEndReason {
	if !errors.Is(readErr, io.EOF) || !r.requireSSE {
		return classifyStreamReadEnd(r.ctx, readErr)
	}
	r.statusMu.Lock()
	r.finishPendingSSELocked()
	terminal := r.terminal
	r.statusMu.Unlock()
	switch terminal {
	case sseTerminalSuccess:
		return StreamEndReasonCompleted
	case sseTerminalFailure:
		return StreamEndReasonUpstreamError
	default:
		return StreamEndReasonClosedBeforeEOF
	}
}

func (r *streamStatusReadCloser) observeSSETerminal(payload []byte) {
	r.statusMu.Lock()
	defer r.statusMu.Unlock()
	for len(payload) > 0 {
		newline := bytes.IndexByte(payload, '\n')
		if newline < 0 {
			r.appendSSELineLocked(payload)
			return
		}
		r.appendSSELineLocked(payload[:newline])
		r.finishSSELineLocked()
		payload = payload[newline+1:]
	}
}

func (r *streamStatusReadCloser) appendSSELineLocked(payload []byte) {
	const maxSSEFieldBytes = 256 << 10
	if r.lineOverflow {
		return
	}
	if len(r.sseLine)+len(payload) > maxSSEFieldBytes {
		r.sseLine = nil
		r.lineOverflow = true
		return
	}
	r.sseLine = append(r.sseLine, payload...)
}

func (r *streamStatusReadCloser) finishSSELineLocked() {
	if r.lineOverflow {
		r.sseLine = nil
		r.lineOverflow = false
		return
	}
	line := strings.TrimSuffix(string(r.sseLine), "\r")
	r.sseLine = r.sseLine[:0]
	if line == "" {
		r.finishSSEEventLocked()
		return
	}
	if strings.HasPrefix(line, ":") {
		return
	}
	field, value, found := strings.Cut(line, ":")
	if !found {
		return
	}
	value = strings.TrimPrefix(value, " ")
	switch field {
	case "event":
		r.sseEvent = strings.TrimSpace(value)
	case "data":
		const maxSSEFieldBytes = 256 << 10
		if r.dataOverflow {
			return
		}
		additional := len(value)
		if len(r.sseData) > 0 {
			additional++
		}
		if len(r.sseData)+additional > maxSSEFieldBytes {
			r.sseData = nil
			r.dataOverflow = true
			return
		}
		if len(r.sseData) > 0 {
			r.sseData = append(r.sseData, '\n')
		}
		r.sseData = append(r.sseData, value...)
	}
}

func (r *streamStatusReadCloser) finishPendingSSELocked() {
	if len(r.sseLine) > 0 || r.lineOverflow {
		r.finishSSELineLocked()
	}
	if r.sseEvent != "" || len(r.sseData) > 0 || r.dataOverflow {
		r.finishSSEEventLocked()
	}
}

func (r *streamStatusReadCloser) finishSSEEventLocked() {
	state := classifySSETerminalEvent(r.sseEvent, r.sseData, r.dataOverflow)
	if state == sseTerminalFailure || (state == sseTerminalSuccess && r.terminal == sseTerminalMissing) {
		r.terminal = state
	}
	r.sseEvent = ""
	r.sseData = r.sseData[:0]
	r.dataOverflow = false
}

func classifySSETerminalEvent(event string, data []byte, overflow bool) sseTerminalState {
	switch strings.ToLower(strings.TrimSpace(event)) {
	case "response.failed", "response.incomplete", "error":
		return sseTerminalFailure
	case "response.completed", "response.done", "message_stop":
		return sseTerminalSuccess
	}
	if overflow {
		return sseTerminalMissing
	}
	data = bytes.TrimSpace(data)
	if bytes.Equal(data, []byte("[DONE]")) {
		return sseTerminalSuccess
	}
	var envelope struct {
		Type       string `json:"type"`
		Candidates []struct {
			FinishReason string `json:"finishReason"`
		} `json:"candidates"`
		Response *struct {
			Candidates []struct {
				FinishReason string `json:"finishReason"`
			} `json:"candidates"`
		} `json:"response"`
	}
	if len(data) == 0 || json.Unmarshal(data, &envelope) != nil {
		return sseTerminalMissing
	}
	switch strings.ToLower(strings.TrimSpace(envelope.Type)) {
	case "response.failed", "response.incomplete", "error":
		return sseTerminalFailure
	case "response.completed", "response.done", "message_stop":
		return sseTerminalSuccess
	}
	for _, candidate := range envelope.Candidates {
		if strings.TrimSpace(candidate.FinishReason) != "" {
			return sseTerminalSuccess
		}
	}
	if envelope.Response != nil {
		for _, candidate := range envelope.Response.Candidates {
			if strings.TrimSpace(candidate.FinishReason) != "" {
				return sseTerminalSuccess
			}
		}
	}
	return sseTerminalMissing
}

func isEventStreamContentType(value string) bool {
	mediaType, _, err := mime.ParseMediaType(strings.TrimSpace(value))
	return err == nil && strings.EqualFold(mediaType, "text/event-stream")
}

func (r *streamStatusReadCloser) Close() error {
	closeErr := r.ReadCloser.Close()
	r.once.Do(func() {
		_ = r.recorder.setStreamStatusForAttempt(r.attempt, r.classifyCloseEnd(closeErr))
	})
	return closeErr
}

func (r *streamStatusReadCloser) classifyCloseEnd(closeErr error) StreamEndReason {
	if reason := classifyStreamCloseEnd(r.ctx, closeErr); reason != StreamEndReasonClosedBeforeEOF || !r.requireSSE {
		return reason
	}
	r.statusMu.Lock()
	r.finishPendingSSELocked()
	terminal := r.terminal
	r.statusMu.Unlock()
	switch terminal {
	case sseTerminalSuccess:
		return StreamEndReasonCompleted
	case sseTerminalFailure:
		return StreamEndReasonUpstreamError
	default:
		return StreamEndReasonClosedBeforeEOF
	}
}

func classifyStreamCloseEnd(ctx context.Context, closeErr error) StreamEndReason {
	if ctx != nil {
		switch ctx.Err() {
		case context.DeadlineExceeded:
			return StreamEndReasonTimeout
		case context.Canceled:
			return StreamEndReasonClientDisconnect
		}
	}
	if closeErr != nil {
		return classifyStreamReadEnd(ctx, closeErr)
	}
	return StreamEndReasonClosedBeforeEOF
}

func classifyStreamReadEnd(ctx context.Context, readErr error) StreamEndReason {
	if errors.Is(readErr, io.EOF) {
		return StreamEndReasonCompleted
	}
	if ctx != nil {
		switch ctx.Err() {
		case context.DeadlineExceeded:
			return StreamEndReasonTimeout
		case context.Canceled:
			return StreamEndReasonClientDisconnect
		}
	}
	if errors.Is(readErr, context.DeadlineExceeded) {
		return StreamEndReasonTimeout
	}
	return StreamEndReasonUpstreamError
}
