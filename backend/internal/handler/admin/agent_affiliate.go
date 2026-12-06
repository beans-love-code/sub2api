package admin

import (
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/gin-gonic/gin"
	"strconv"
)

func (h *AffiliateHandler) ListAgents(c *gin.Context) {
	items, err := h.affiliateService.AdminListAgents(c.Request.Context())
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, items)
}
func (h *AffiliateHandler) AgentPolicy(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("user_id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid user_id")
		return
	}
	p, err := h.affiliateService.AgentPolicy(c.Request.Context(), id)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, p)
}
func (h *AffiliateHandler) SetAgentPolicy(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("user_id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid user_id")
		return
	}
	var req struct {
		Enabled *bool    `json:"enabled" binding:"required"`
		Rate    *float64 `json:"rebate_rate_percent"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, "Invalid request: "+err.Error())
		return
	}
	rate := 5.0
	if req.Rate != nil {
		rate = *req.Rate
	}
	if err := h.affiliateService.AdminSetAgent(c.Request.Context(), id, *req.Enabled, rate); err != nil {
		response.ErrorFrom(c, err)
		return
	}
	p, err := h.affiliateService.AgentPolicy(c.Request.Context(), id)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, p)
}
