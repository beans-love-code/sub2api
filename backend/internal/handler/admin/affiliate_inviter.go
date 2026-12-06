package admin

import (
	"encoding/json"
	"strconv"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
)

func (h *AffiliateHandler) GetInviter(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("user_id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid user_id")
		return
	}
	out, err := h.affiliateService.AdminGetInviter(c.Request.Context(), id)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, out)
}

func (h *AffiliateHandler) SetInviter(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("user_id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid user_id")
		return
	}
	var req struct {
		InviterID         json.RawMessage `json:"inviter_id"`
		ExpectedInviterID json.RawMessage `json:"expected_inviter_id"`
	}
	if err = c.ShouldBindJSON(&req); err != nil || len(req.InviterID) == 0 || len(req.ExpectedInviterID) == 0 {
		response.BadRequest(c, "inviter_id and expected_inviter_id are required (ID or null)")
		return
	}
	var inviterID, expectedID *int64
	if json.Unmarshal(req.InviterID, &inviterID) != nil || json.Unmarshal(req.ExpectedInviterID, &expectedID) != nil {
		response.BadRequest(c, "Invalid inviter ID")
		return
	}
	actor, ok := middleware.GetAuthSubjectFromContext(c)
	if !ok {
		response.Unauthorized(c, "Authorization required")
		return
	}
	if err = h.affiliateService.AdminSetInviter(c.Request.Context(), id, inviterID, expectedID, actor.UserID); err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, gin.H{"user_id": id, "inviter_id": inviterID})
}
