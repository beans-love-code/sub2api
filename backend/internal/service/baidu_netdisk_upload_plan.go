package service

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

type BaiduNetdiskUploadPlanSource struct {
	SourceAuditFileID int64  `json:"source_audit_file_id"`
	SHA256            string `json:"sha256"`
}

type BaiduNetdiskUploadPlan struct {
	ArchiveVersion int
	AccountID      int64
	ModelGroupID   int64
	RemoteDir      string
	SourceDate     time.Time
	Sources        []BaiduNetdiskUploadPlanSource
}

type baiduNetdiskUploadPlanCanonical struct {
	ArchiveVersion int                            `json:"archive_version"`
	AccountID      int64                          `json:"account_id"`
	ModelGroupID   int64                          `json:"model_group_id"`
	RemoteDir      string                         `json:"remote_dir"`
	SourceDate     string                         `json:"source_date"`
	Sources        []BaiduNetdiskUploadPlanSource `json:"sources"`
}

func BuildBaiduNetdiskUploadPlanKey(plan BaiduNetdiskUploadPlan) (string, error) {
	if plan.ArchiveVersion < 1 {
		return "", errors.New("upload plan archive version is required")
	}
	if plan.AccountID <= 0 || plan.ModelGroupID <= 0 {
		return "", errors.New("upload plan account and model group are required")
	}
	remoteDir, err := cleanRemoteDir(plan.RemoteDir)
	if err != nil {
		return "", err
	}
	if plan.SourceDate.IsZero() {
		return "", errors.New("upload plan source date is required")
	}
	if len(plan.Sources) == 0 {
		return "", errors.New("upload plan sources are required")
	}

	sources := append([]BaiduNetdiskUploadPlanSource(nil), plan.Sources...)
	for index := range sources {
		sources[index].SHA256 = strings.ToLower(strings.TrimSpace(sources[index].SHA256))
		if sources[index].SourceAuditFileID <= 0 {
			return "", errors.New("upload plan source id is required")
		}
		decoded, decodeErr := hex.DecodeString(sources[index].SHA256)
		if decodeErr != nil || len(decoded) != sha256.Size {
			return "", errors.New("upload plan source sha256 is invalid")
		}
	}
	sort.Slice(sources, func(i, j int) bool {
		if sources[i].SourceAuditFileID == sources[j].SourceAuditFileID {
			return sources[i].SHA256 < sources[j].SHA256
		}
		return sources[i].SourceAuditFileID < sources[j].SourceAuditFileID
	})
	for index := 1; index < len(sources); index++ {
		if sources[index-1].SourceAuditFileID == sources[index].SourceAuditFileID {
			return "", fmt.Errorf("upload plan source %d is duplicated", sources[index].SourceAuditFileID)
		}
	}

	canonical, err := json.Marshal(baiduNetdiskUploadPlanCanonical{
		ArchiveVersion: plan.ArchiveVersion,
		AccountID:      plan.AccountID,
		ModelGroupID:   plan.ModelGroupID,
		RemoteDir:      remoteDir,
		SourceDate:     plan.SourceDate.UTC().Format("2006-01-02"),
		Sources:        sources,
	})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(canonical)
	return fmt.Sprintf("v%d:%s", plan.ArchiveVersion, hex.EncodeToString(digest[:])), nil
}
