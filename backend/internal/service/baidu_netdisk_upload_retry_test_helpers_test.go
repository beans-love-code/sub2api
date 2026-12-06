package service

import (
	"testing"
	"time"
)

func TestBaiduUploadTestRetryDelayMatchesRepositorySchedule(t *testing.T) {
	for _, testCase := range []struct {
		attempts int
		want     time.Duration
	}{
		{attempts: 0, want: 0},
		{attempts: 1, want: 30 * time.Second},
		{attempts: 2, want: time.Minute},
		{attempts: 3, want: 2 * time.Minute},
		{attempts: 4, want: 4 * time.Minute},
		{attempts: 5, want: 8 * time.Minute},
		{attempts: 6, want: 16 * time.Minute},
		{attempts: 7, want: 30 * time.Minute},
		{attempts: 20, want: 30 * time.Minute},
	} {
		if got := baiduUploadTestRetryDelay(testCase.attempts); got != testCase.want {
			t.Fatalf("baiduUploadTestRetryDelay(%d) = %s, want %s", testCase.attempts, got, testCase.want)
		}
	}
}

func baiduUploadTestRetryDelay(attempts int) time.Duration {
	switch attempts {
	case 1:
		return 30 * time.Second
	case 2:
		return time.Minute
	case 3:
		return 2 * time.Minute
	case 4:
		return 4 * time.Minute
	case 5:
		return 8 * time.Minute
	case 6:
		return 16 * time.Minute
	default:
		if attempts >= 7 {
			return 30 * time.Minute
		}
		return 0
	}
}

func baiduUploadTestRetryDue(updatedAt time.Time, attempts int, now time.Time) bool {
	return !updatedAt.Add(baiduUploadTestRetryDelay(attempts)).After(now)
}

func baiduUploadTestPackagingClaim(job BaiduNetdiskUploadJob, now time.Time, maxAttempts int) (bool, bool) {
	if job.Status == BaiduUploadJobPackaging {
		if job.LeaseUntil == nil {
			return job.Attempts < maxAttempts, true
		}
		if job.LeaseUntil.Before(now) && job.Attempts <= maxAttempts {
			return true, false
		}
	}
	if job.Status == BaiduUploadJobFailed &&
		job.FailurePhase == BaiduUploadFailurePackaging &&
		job.Attempts < maxAttempts &&
		baiduUploadTestRetryDue(job.UpdatedAt, job.Attempts, now) {
		return true, true
	}
	return false, false
}

func baiduUploadTestQueueClaim(job BaiduNetdiskUploadJob, now time.Time, maxAttempts int) (bool, bool) {
	if job.Status == BaiduUploadJobReady {
		if job.LeaseUntil == nil {
			return job.Attempts < maxAttempts, true
		}
		if job.LeaseUntil.Before(now) && job.Attempts <= maxAttempts {
			return true, false
		}
	}
	if job.Status == BaiduUploadJobUploading &&
		job.LeaseUntil != nil && job.LeaseUntil.Before(now) &&
		job.Attempts <= maxAttempts {
		return true, false
	}
	legacyUploadFailure := job.ArchiveVersion == 1 && job.FailurePhase == BaiduUploadFailureNone
	if job.Status == BaiduUploadJobFailed &&
		(job.FailurePhase == BaiduUploadFailureUploading || legacyUploadFailure) &&
		job.Attempts < maxAttempts &&
		baiduUploadTestRetryDue(job.UpdatedAt, job.Attempts, now) {
		return true, true
	}
	return false, false
}
