package admin

import (
	"encoding/json"
	"strconv"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
)

func (h *AffiliateHandler) ListAgentCustomers(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("user_id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid user_id")
		return
	}
	page, size := response.ParsePagination(c)
	if size > 100 {
		size = 100
	}
	items, total, err := h.affiliateService.AdminListAgentCustomers(c.Request.Context(), id, page, size, c.Query("search"))
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Paginated(c, items, total, page, size)
}

func (h *AffiliateHandler) AddAgentCustomers(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("user_id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid user_id")
		return
	}
	var req struct {
		UserIDs []int64 `json:"user_ids" binding:"required,min=1,max=100"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, "请选择 1 到 100 位客户")
		return
	}
	actor, ok := middleware.GetAuthSubjectFromContext(c)
	if !ok {
		response.Unauthorized(c, "Authorization required")
		return
	}
	result, err := h.affiliateService.AdminAddAgentCustomers(c.Request.Context(), id, req.UserIDs, actor.UserID)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, result)
}

func (h *AffiliateHandler) SetAgentCustomerRebateRate(c *gin.Context) {
	agentID, err := strconv.ParseInt(c.Param("user_id"), 10, 64)
	if err != nil || agentID <= 0 {
		response.BadRequest(c, "Invalid user_id")
		return
	}
	customerID, err := strconv.ParseInt(c.Param("customer_id"), 10, 64)
	if err != nil || customerID <= 0 {
		response.BadRequest(c, "Invalid customer_id")
		return
	}
	var req struct {
		Rate json.RawMessage `json:"rebate_rate_percent"`
	}
	var rate *float64
	if err := c.ShouldBindJSON(&req); err != nil || len(req.Rate) == 0 || json.Unmarshal(req.Rate, &rate) != nil {
		response.BadRequest(c, "请提供数字返利比例，或使用 null 恢复代理商默认比例")
		return
	}
	actor, ok := middleware.GetAuthSubjectFromContext(c)
	if !ok {
		response.Unauthorized(c, "Authorization required")
		return
	}
	rates, err := h.affiliateService.AdminSetAgentCustomerRebateRate(c.Request.Context(), agentID, customerID, actor.UserID, rate)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, rates)
}
