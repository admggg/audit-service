package handler

import (
	"audit-service/internal/service"
	"encoding/json"
	"net/http"
	"time"
)

type AdminHandler struct {
	service *service.RebuildService
}

func NewAdminHandler(service *service.RebuildService) *AdminHandler {
	return &AdminHandler{service: service}
}

// RebuildStats godoc
// @Summary      Rebuild statistics from Kafka
// @Description  Replays events from Kafka for the given period and recalculates stats_cache
// @Tags         admin
// @Produce      json
// @Param        from  query  string  true  "Start datetime (RFC3339 or YYYY-MM-DD)"
// @Param        to    query  string  true  "End datetime (RFC3339 or YYYY-MM-DD)"
// @Success      200   {object}  model.RebuildStatsResult
// @Failure      400   {string}  string
// @Failure      500   {string}  string
// @Router       /api/admin/rebuild-stats [post]
func (h *AdminHandler) RebuildStats(w http.ResponseWriter, r *http.Request) {
	fromStr := r.URL.Query().Get("from")
	toStr := r.URL.Query().Get("to")

	if fromStr == "" || toStr == "" {
		http.Error(w, "from and to query params are required", http.StatusBadRequest)
		return
	}

	from, err := parseFlexibleTime(fromStr)
	if err != nil {
		http.Error(w, "invalid from: use YYYY-MM-DD or RFC3339", http.StatusBadRequest)
		return
	}

	to, err := parseFlexibleTime(toStr)
	if err != nil {
		http.Error(w, "invalid to: use YYYY-MM-DD or RFC3339", http.StatusBadRequest)
		return
	}

	if !to.After(from) {
		http.Error(w, "to must be after from", http.StatusBadRequest)
		return
	}

	result, err := h.service.Rebuild(r.Context(), from, to)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func parseFlexibleTime(value string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, value); err == nil {
		return t, nil
	}
	t, err := time.Parse("2006-01-02", value)
	if err != nil {
		return time.Time{}, err
	}
	return t, nil
}
