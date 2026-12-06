package requestaudit

import "strings"

// spoolCapturePolicy is persisted with the first metadata frame so recovery
// uses the policy selected when the request started, not a newer runtime config.
type spoolCapturePolicy struct {
	ModelAllowlist          []string `json:"model_allowlist"`
	ExcludedUserIDs         []int64  `json:"excluded_user_ids,omitempty"`
	CaptureUpstreamRequests bool     `json:"capture_upstream_requests"`
	CaptureStreamEvents     bool     `json:"capture_stream_events"`
}

func capturePolicyFromSnapshot(snapshot *Snapshot) *spoolCapturePolicy {
	if snapshot == nil {
		return nil
	}
	config := snapshot.RuntimeConfig()
	return &spoolCapturePolicy{
		ModelAllowlist:          append([]string(nil), config.ModelAllowlist...),
		ExcludedUserIDs:         append([]int64(nil), config.ExcludedUserIDs...),
		CaptureUpstreamRequests: snapshot.CaptureUpstreamRequests(),
		CaptureStreamEvents:     snapshot.CaptureStreamEvents(),
	}
}

func (p *spoolCapturePolicy) allowsModel(models ...string) bool {
	if p == nil || len(p.ModelAllowlist) == 0 {
		return true
	}
	for _, model := range models {
		model = strings.ToLower(strings.TrimSpace(model))
		for _, allowed := range p.ModelAllowlist {
			if model != "" && model == strings.ToLower(strings.TrimSpace(allowed)) {
				return true
			}
		}
	}
	return false
}

func (p *spoolCapturePolicy) excludesUser(userID int64) bool {
	if p == nil {
		return false
	}
	for _, excluded := range p.ExcludedUserIDs {
		if userID == excluded {
			return true
		}
	}
	return false
}

func (p *spoolCapturePolicy) capturesUpstreamRequests() bool {
	return p == nil || p.CaptureUpstreamRequests
}

func (p *spoolCapturePolicy) capturesStreamEvents() bool {
	return p == nil || p.CaptureStreamEvents
}
