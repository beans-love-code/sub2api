package handler

import (
	"errors"

	"github.com/Wei-Shaw/sub2api/internal/requestaudit"
	"github.com/gin-gonic/gin"
)

func prepareRequestAuditBeforeStreamingWrite(c *gin.Context) error {
	recorder := requestaudit.FromContext(c)
	if recorder == nil {
		return nil
	}
	return recorder.PrepareStreamingWrite()
}

func stopForRequestAuditFailure(err error, release func()) bool {
	if !errors.Is(err, requestaudit.ErrAuditUnavailable) {
		return false
	}
	if release != nil {
		release()
	}
	return true
}
