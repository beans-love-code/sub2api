package service

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBuildBaiduNetdiskUploadPlanKeyIsDeterministic(t *testing.T) {
	instant := time.Date(2026, time.August, 17, 1, 30, 0, 0, time.UTC)
	plan := BaiduNetdiskUploadPlan{
		ArchiveVersion: 2,
		AccountID:      7,
		ModelGroupID:   8,
		RemoteDir:      "audit\\gpt-5/./",
		SourceDate:     instant.In(time.FixedZone("UTC-7", -7*60*60)),
		Sources: []BaiduNetdiskUploadPlanSource{
			{SourceAuditFileID: 102, SHA256: strings.Repeat("B", 64)},
			{SourceAuditFileID: 101, SHA256: strings.Repeat("a", 64)},
		},
	}
	original := append([]BaiduNetdiskUploadPlanSource(nil), plan.Sources...)

	key, err := BuildBaiduNetdiskUploadPlanKey(plan)

	require.NoError(t, err)
	require.Equal(t, "v2:9ea408c4837c2cd6e829ec8ab2a7c73fdad93240766f331001995cb754f9a079", key)
	require.Equal(t, original, plan.Sources, "plan key construction must not reorder caller-owned input")

	plan.Sources[0], plan.Sources[1] = plan.Sources[1], plan.Sources[0]
	reordered, err := BuildBaiduNetdiskUploadPlanKey(plan)
	require.NoError(t, err)
	require.Equal(t, key, reordered)
}

func TestBuildBaiduNetdiskUploadPlanKeyRejectsInvalidIdentity(t *testing.T) {
	valid := BaiduNetdiskUploadPlan{
		ArchiveVersion: 2,
		AccountID:      7,
		ModelGroupID:   8,
		RemoteDir:      "audit/gpt-5",
		SourceDate:     time.Date(2026, time.August, 17, 0, 0, 0, 0, time.UTC),
		Sources: []BaiduNetdiskUploadPlanSource{
			{SourceAuditFileID: 101, SHA256: strings.Repeat("a", 64)},
		},
	}
	tests := []struct {
		name   string
		mutate func(*BaiduNetdiskUploadPlan)
	}{
		{name: "archive version", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.ArchiveVersion = 0 }},
		{name: "account", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.AccountID = 0 }},
		{name: "model group", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.ModelGroupID = 0 }},
		{name: "remote directory", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.RemoteDir = "../escape" }},
		{name: "source date", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.SourceDate = time.Time{} }},
		{name: "sources", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.Sources = nil }},
		{name: "source id", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.Sources[0].SourceAuditFileID = 0 }},
		{name: "source sha", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.Sources[0].SHA256 = "not-a-sha" }},
		{name: "duplicate source", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.Sources = append(plan.Sources, plan.Sources[0]) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan := valid
			plan.Sources = append([]BaiduNetdiskUploadPlanSource(nil), valid.Sources...)
			tt.mutate(&plan)
			_, err := BuildBaiduNetdiskUploadPlanKey(plan)
			require.Error(t, err)
		})
	}
}

func TestBuildBaiduNetdiskUploadPlanKeyChangesWithIdentity(t *testing.T) {
	base := BaiduNetdiskUploadPlan{
		ArchiveVersion: 2,
		AccountID:      7,
		ModelGroupID:   8,
		RemoteDir:      "audit/gpt-5",
		SourceDate:     time.Date(2026, time.August, 17, 0, 0, 0, 0, time.UTC),
		Sources: []BaiduNetdiskUploadPlanSource{
			{SourceAuditFileID: 101, SHA256: strings.Repeat("a", 64)},
		},
	}
	baseKey, err := BuildBaiduNetdiskUploadPlanKey(base)
	require.NoError(t, err)

	tests := []struct {
		name   string
		mutate func(*BaiduNetdiskUploadPlan)
	}{
		{name: "archive version", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.ArchiveVersion++ }},
		{name: "account", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.AccountID++ }},
		{name: "model group", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.ModelGroupID++ }},
		{name: "remote directory", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.RemoteDir = "audit/gpt-5-alt" }},
		{name: "source date", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.SourceDate = plan.SourceDate.Add(24 * time.Hour) }},
		{name: "source id", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.Sources[0].SourceAuditFileID++ }},
		{name: "source sha", mutate: func(plan *BaiduNetdiskUploadPlan) { plan.Sources[0].SHA256 = strings.Repeat("b", 64) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan := base
			plan.Sources = append([]BaiduNetdiskUploadPlanSource(nil), base.Sources...)
			tt.mutate(&plan)
			key, err := BuildBaiduNetdiskUploadPlanKey(plan)
			require.NoError(t, err)
			require.NotEqual(t, baseKey, key)
		})
	}
}
