package service

type BaiduNetdiskUploadRetryDisposition string

const (
	BaiduNetdiskUploadRetryJobRequeued           BaiduNetdiskUploadRetryDisposition = "job_requeued"
	BaiduNetdiskUploadRetryRequeuedForReplanning BaiduNetdiskUploadRetryDisposition = "requeued_for_replanning"
)

type BaiduNetdiskUploadRetryResult struct {
	Disposition     BaiduNetdiskUploadRetryDisposition `json:"disposition"`
	Job             *BaiduNetdiskUploadJob             `json:"job,omitempty"`
	RetiredJobID    int64                              `json:"retired_job_id,omitempty"`
	RequeuedItemIDs []int64                            `json:"requeued_item_ids,omitempty"`
}
