package requestaudit

import (
	"sync/atomic"
)

type Metrics struct {
	activeRecorders atomic.Int64
	queueDepth      atomic.Int64
	incoming        atomic.Int64
	completed       atomic.Int64
	finalized       atomic.Int64
	failed          atomic.Int64
	truncated       atomic.Int64
	dropped         atomic.Int64
	deferred        atomic.Int64
}

type MetricsSnapshot struct {
	ActiveRecorders int64 `json:"active_recorders"`
	QueueDepth      int64 `json:"queue_depth"`
	Incoming        int64 `json:"incoming_total"`
	Completed       int64 `json:"completed_total"`
	Finalized       int64 `json:"finalized"`
	Failed          int64 `json:"failed"`
	Truncated       int64 `json:"truncated"`
	Dropped         int64 `json:"dropped"`
	Deferred        int64 `json:"deferred"`
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	if m == nil {
		return MetricsSnapshot{}
	}
	return MetricsSnapshot{
		ActiveRecorders: m.activeRecorders.Load(), QueueDepth: m.queueDepth.Load(),
		Incoming: m.incoming.Load(), Completed: m.completed.Load(),
		Finalized: m.finalized.Load(), Failed: m.failed.Load(),
		Truncated: m.truncated.Load(), Dropped: m.dropped.Load(),
		Deferred: m.deferred.Load(),
	}
}
