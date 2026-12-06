package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// RequestAuditUploadRoundService creates and resumes durable bounded scans.
// Queue processing remains the worker's responsibility.
type RequestAuditUploadRoundService struct {
	repository BaiduNetdiskUploadRoundRepository
	allocator  *RequestAuditUploadAllocator
	now        func() time.Time
}

func NewRequestAuditUploadRoundService(uploads BaiduNetdiskUploadRepository, allocator *RequestAuditUploadAllocator) *RequestAuditUploadRoundService {
	repository, _ := uploads.(BaiduNetdiskUploadRoundRepository)
	return &RequestAuditUploadRoundService{repository: repository, allocator: allocator, now: time.Now}
}

func (s *RequestAuditUploadRoundService) Create(ctx context.Context, trigger BaiduNetdiskUploadRoundTrigger, adminUserID *int64) (BaiduNetdiskUploadRound, bool, error) {
	if s == nil || s.repository == nil {
		return BaiduNetdiskUploadRound{}, false, errors.New("upload round service is unavailable")
	}
	if trigger != BaiduUploadRoundManual && trigger != BaiduUploadRoundAutomatic {
		return BaiduNetdiskUploadRound{}, false, errors.New("upload round trigger is invalid")
	}
	if trigger == BaiduUploadRoundManual {
		if adminUserID == nil || *adminUserID <= 0 {
			return BaiduNetdiskUploadRound{}, false, errors.New("manual upload round requires an administrator")
		}
	} else {
		adminUserID = nil
	}
	return s.repository.CreateOrGetActiveRound(ctx, trigger, adminUserID)
}

func (s *RequestAuditUploadRoundService) Get(ctx context.Context, id int64) (BaiduNetdiskUploadRound, error) {
	if s == nil || s.repository == nil {
		return BaiduNetdiskUploadRound{}, errors.New("upload round service is unavailable")
	}
	return s.repository.GetUploadRound(ctx, id)
}

func (s *RequestAuditUploadRoundService) Active(ctx context.Context) (BaiduNetdiskUploadRound, bool, error) {
	if s == nil || s.repository == nil {
		return BaiduNetdiskUploadRound{}, false, errors.New("upload round service is unavailable")
	}
	return s.repository.GetActiveUploadRound(ctx)
}

func (s *RequestAuditUploadRoundService) LatestFailedAutomatic(ctx context.Context) (BaiduNetdiskUploadRound, bool, error) {
	if s == nil || s.repository == nil {
		return BaiduNetdiskUploadRound{}, false, errors.New("upload round service is unavailable")
	}
	return s.repository.GetLatestFailedAutomaticUploadRound(ctx)
}

func (s *RequestAuditUploadRoundService) RunOnce(ctx context.Context, roundID int64, limit int) (BaiduNetdiskUploadRound, int, error) {
	if s == nil || s.repository == nil || s.allocator == nil {
		return BaiduNetdiskUploadRound{}, 0, errors.New("upload round service is unavailable")
	}
	round, err := s.repository.GetUploadRound(ctx, roundID)
	if err != nil {
		return BaiduNetdiskUploadRound{}, 0, err
	}
	switch round.Status {
	case BaiduUploadRoundPending, BaiduUploadRoundScanning:
	case BaiduUploadRoundRunning, BaiduUploadRoundCompleted, BaiduUploadRoundPaused:
		return round, 0, nil
	case BaiduUploadRoundFailed:
		return round, 0, errors.New("failed upload round must be retried explicitly")
	default:
		return round, 0, fmt.Errorf("upload round status %q is invalid", round.Status)
	}

	processed, runErr := s.allocator.RunRoundOnce(ctx, round, limit)
	current, getErr := s.repository.GetUploadRound(ctx, round.ID)
	if getErr != nil {
		return BaiduNetdiskUploadRound{}, processed, errors.Join(runErr, getErr)
	}
	if runErr != nil {
		if errors.Is(runErr, ErrRequestAuditUploadAllocationCursorConflict) {
			return current, processed, runErr
		}
		current.Status = BaiduUploadRoundFailed
		current.ErrorMessage = strings.TrimSpace(runErr.Error())
		finishedAt := s.currentTime()
		current.FinishedAt = &finishedAt
		updated, updateErr := s.repository.UpdateUploadRound(ctx, current.ID, uploadRoundUpdate(current))
		return updated, processed, errors.Join(runErr, updateErr)
	}

	if current.NextAuditFileID >= current.MaxAuditFileID || processed == 0 {
		current.NextAuditFileID = current.MaxAuditFileID
		current.Status = BaiduUploadRoundRunning
		current.ErrorMessage = ""
		if current.StartedAt == nil {
			startedAt := s.currentTime()
			current.StartedAt = &startedAt
		}
		updated, updateErr := s.repository.UpdateUploadRound(ctx, current.ID, uploadRoundUpdate(current))
		if updateErr != nil {
			return updated, processed, updateErr
		}
		refreshed, refreshErr := s.repository.RefreshUploadRoundProgress(ctx, current.ID)
		return refreshed, processed, refreshErr
	}
	return current, processed, nil
}

func (s *RequestAuditUploadRoundService) Refresh(ctx context.Context, id int64) (BaiduNetdiskUploadRound, error) {
	if s == nil || s.repository == nil {
		return BaiduNetdiskUploadRound{}, errors.New("upload round service is unavailable")
	}
	return s.repository.RefreshUploadRoundProgress(ctx, id)
}

func (s *RequestAuditUploadRoundService) SetStatus(ctx context.Context, id int64, status BaiduNetdiskUploadRoundStatus, errorMessage string) (BaiduNetdiskUploadRound, error) {
	if s == nil || s.repository == nil {
		return BaiduNetdiskUploadRound{}, errors.New("upload round service is unavailable")
	}
	if !validUploadRoundStatus(status) {
		return BaiduNetdiskUploadRound{}, fmt.Errorf("upload round status %q is invalid", status)
	}
	round, err := s.repository.GetUploadRound(ctx, id)
	if err != nil {
		return BaiduNetdiskUploadRound{}, err
	}
	round.Status = status
	round.ErrorMessage = strings.TrimSpace(errorMessage)
	if status == BaiduUploadRoundCompleted || status == BaiduUploadRoundFailed {
		finishedAt := s.currentTime()
		round.FinishedAt = &finishedAt
	} else {
		round.FinishedAt = nil
	}
	return s.repository.UpdateUploadRound(ctx, round.ID, uploadRoundUpdate(round))
}

func validUploadRoundStatus(status BaiduNetdiskUploadRoundStatus) bool {
	switch status {
	case BaiduUploadRoundPending, BaiduUploadRoundScanning, BaiduUploadRoundRunning, BaiduUploadRoundCompleted, BaiduUploadRoundPaused, BaiduUploadRoundFailed:
		return true
	default:
		return false
	}
}

func (s *RequestAuditUploadRoundService) currentTime() time.Time {
	if s != nil && s.now != nil {
		return s.now()
	}
	return time.Now()
}

func uploadRoundUpdate(round BaiduNetdiskUploadRound) BaiduNetdiskUploadRoundUpdate {
	return BaiduNetdiskUploadRoundUpdate{
		Status:          round.Status,
		NextAuditFileID: round.NextAuditFileID,
		ScannedFiles:    round.ScannedFiles,
		QueuedFiles:     round.QueuedFiles,
		UploadedFiles:   round.UploadedFiles,
		CleanedFiles:    round.CleanedFiles,
		ErrorMessage:    round.ErrorMessage,
		StartedAt:       round.StartedAt,
		FinishedAt:      round.FinishedAt,
	}
}
