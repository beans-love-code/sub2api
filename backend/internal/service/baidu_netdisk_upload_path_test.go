package service

import (
	"testing"
	"time"
)

func TestBuildBaiduNetdiskUploadRemotePath(t *testing.T) {
	date := time.Date(2026, time.July, 28, 23, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	got, err := BuildBaiduNetdiskUploadRemotePath("/apps/sub2api/", date, "claude-fable-5", 165)
	if err != nil {
		t.Fatal(err)
	}
	want := "/apps/sub2api/2026-07-28/claude-fable-5/claude-fable-5-2026-07-28-part-00165.zip"
	if got != want {
		t.Fatalf("path = %q, want %q", got, want)
	}
}

func TestBuildBaiduNetdiskUploadRemotePathRejectsUnsafeValues(t *testing.T) {
	date := time.Date(2026, 7, 28, 0, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		name  string
		root  string
		model string
		part  int
	}{
		{"root outside apps", "/tmp/sub2api", "gpt-5", 1},
		{"model escape", "/apps/sub2api", "../gpt-5", 1},
		{"zero part", "/apps/sub2api", "gpt-5", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := BuildBaiduNetdiskUploadRemotePath(test.root, date, test.model, test.part); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}
