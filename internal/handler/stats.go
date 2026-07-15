package handler

import (
	"audit-service/internal/model"
	"audit-service/internal/service"
	"encoding/json"
	"net/http"
)

type StatsHandler struct {
	service *service.StatsService
}

func NewStatsHandler(service *service.StatsService) *StatsHandler {
	return &StatsHandler{service: service}
}

// Get godoc
// @Summary      Get aggregated statistics
// @Description  Returns action counts grouped by action type or day from PostgreSQL
// @Tags         stats
// @Produce      json
// @Param        user_id   query  string  false  "User ID"
// @Param        group_by  query  string  true   "Grouping: action or day"
// @Success      200       {object}  model.StatsResponse
// @Failure      400       {string}  string
// @Failure      500       {string}  string
// @Router       /api/stats [get]
func (h *StatsHandler) Get(w http.ResponseWriter, r *http.Request) {
	filter := model.StatsFilter{
		UserID:  r.URL.Query().Get("user_id"),
		GroupBy: r.URL.Query().Get("group_by"),
	}

	result, err := h.service.Get(r.Context(), filter)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}
