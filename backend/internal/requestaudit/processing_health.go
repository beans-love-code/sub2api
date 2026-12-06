package requestaudit

import (
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type SpoolStateSnapshot struct {
	Open                    int64      `json:"open"`
	StaleOpen               int64      `json:"stale_open"`
	Ready                   int64      `json:"ready"`
	Processing              int64      `json:"processing"`
	Failed                  int64      `json:"failed"`
	Quarantine              int64      `json:"quarantine"`
	Pending                 int64      `json:"pending"`
	OldestPendingAt         *time.Time `json:"oldest_pending_at,omitempty"`
	OldestPendingAgeSeconds int64      `json:"oldest_pending_age_seconds"`
}

type ProcessingRateSnapshot struct {
	Ready               bool    `json:"ready"`
	WindowSeconds       int64   `json:"window_seconds"`
	IncomingPerSecond   float64 `json:"incoming_per_second"`
	CompletionPerSecond float64 `json:"completion_per_second"`
	NetPerSecond        float64 `json:"net_per_second"`
	ETASEconds          *int64  `json:"eta_seconds,omitempty"`
}

const (
	processingHealthCaughtUp      = "caught_up"
	processingHealthCatchingUp    = "catching_up"
	processingHealthCannotCatchUp = "cannot_catch_up"
	processingHealthBlocked       = "blocked"
)

type ProcessingHealthSnapshot struct {
	State  string   `json:"state"`
	Issues []string `json:"issues,omitempty"`
}

func deriveProcessingHealth(spool SpoolStateSnapshot, rates ProcessingRateSnapshot, started, infrastructureOK, hasError bool) ProcessingHealthSnapshot {
	issues := make([]string, 0, 3)
	if spool.Quarantine > 0 {
		issues = append(issues, "quarantine")
	}
	if hasError {
		issues = append(issues, "last_error")
	}
	if started && !infrastructureOK {
		issues = append(issues, "infrastructure_unready")
	}
	if len(issues) > 0 {
		return ProcessingHealthSnapshot{State: processingHealthBlocked, Issues: issues}
	}
	if spool.Pending == 0 {
		return ProcessingHealthSnapshot{State: processingHealthCaughtUp}
	}
	if rates.Ready && rates.NetPerSecond > 0.1 {
		return ProcessingHealthSnapshot{State: processingHealthCannotCatchUp, Issues: []string{"backlog_growing"}}
	}
	return ProcessingHealthSnapshot{State: processingHealthCatchingUp}
}

type processingRateSample struct {
	at        time.Time
	incoming  int64
	completed int64
}

type processingRateWindow struct {
	mu      sync.Mutex
	minSpan time.Duration
	samples []processingRateSample
}

func newProcessingRateWindow(minSpan time.Duration) *processingRateWindow {
	if minSpan <= 0 {
		minSpan = 30 * time.Second
	}
	return &processingRateWindow{minSpan: minSpan, samples: make([]processingRateSample, 0, 64)}
}

func (w *processingRateWindow) Observe(at time.Time, incoming, completed, pending int64) ProcessingRateSnapshot {
	if w == nil {
		return ProcessingRateSnapshot{}
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	at = at.UTC()
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.samples) > 0 {
		last := w.samples[len(w.samples)-1]
		if incoming < last.incoming || completed < last.completed {
			w.samples = w.samples[:0]
		}
	}
	w.samples = append(w.samples, processingRateSample{at: at, incoming: incoming, completed: completed})
	const maxWindowSpan = 5 * time.Minute
	for len(w.samples) > 1 && at.Sub(w.samples[0].at) > maxWindowSpan {
		w.samples = w.samples[1:]
	}
	if len(w.samples) < 2 {
		return ProcessingRateSnapshot{}
	}
	first := w.samples[0]
	span := at.Sub(first.at)
	if span < w.minSpan || span <= 0 {
		return ProcessingRateSnapshot{}
	}
	seconds := span.Seconds()
	incomingRate := float64(incoming-first.incoming) / seconds
	completionRate := float64(completed-first.completed) / seconds
	netRate := incomingRate - completionRate
	result := ProcessingRateSnapshot{
		Ready:               true,
		WindowSeconds:       int64(span / time.Second),
		IncomingPerSecond:   incomingRate,
		CompletionPerSecond: completionRate,
		NetPerSecond:        netRate,
	}
	if pending > 0 && netRate < 0 {
		eta := int64(math.Ceil(float64(pending) / -netRate))
		if eta >= 0 {
			result.ETASEconds = &eta
		}
	}
	return result
}

func collectSpoolState(root string, staleAfter time.Duration, now time.Time) (SpoolStateSnapshot, error) {
	var snapshot SpoolStateSnapshot
	if staleAfter <= 0 {
		staleAfter = 5 * time.Minute
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	spoolDir := filepath.Join(root, ".spool")
	if _, err := os.Lstat(spoolDir); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return snapshot, nil
		}
		return snapshot, err
	}

	err := filepath.WalkDir(spoolDir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, fs.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			return nil
		}
		extension := filepath.Ext(path)
		if extension != ".open" && extension != ".ready" && extension != ".processing" && extension != ".failed" && extension != ".quarantine" {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		modifiedAt := info.ModTime().UTC()
		pending := false
		switch extension {
		case ".open":
			snapshot.Open++
			if now.Sub(modifiedAt) >= staleAfter {
				snapshot.StaleOpen++
				pending = true
			}
		case ".ready":
			snapshot.Ready++
			pending = true
		case ".processing":
			snapshot.Processing++
			pending = true
		case ".failed":
			snapshot.Failed++
			pending = true
		case ".quarantine":
			snapshot.Quarantine++
		}
		if pending {
			snapshot.Pending++
			if snapshot.OldestPendingAt == nil || modifiedAt.Before(*snapshot.OldestPendingAt) {
				oldest := modifiedAt
				snapshot.OldestPendingAt = &oldest
			}
		}
		return nil
	})
	if err != nil {
		return snapshot, err
	}
	if snapshot.OldestPendingAt != nil {
		age := now.Sub(*snapshot.OldestPendingAt)
		if age > 0 {
			snapshot.OldestPendingAgeSeconds = int64(age / time.Second)
		}
	}
	return snapshot, nil
}
