package handler

import (
	"audit-service/internal/model"
	"audit-service/internal/service"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"
)

type AuditHandler struct {
	service *service.AuditService
}

func NewAuditHandler(service *service.AuditService) *AuditHandler {
	return &AuditHandler{service: service}
}

type CreateAuditRequest struct {
	UserID     string         `json:"user_id"`
	Action     string         `json:"action"`
	ResourceID string         `json:"resource_id"`
	Meta       map[string]any `json:"meta"`
}

type CreateAuditResponse struct {
	EventID   string `json:"event_id"`
	Timestamp string `json:"timestamp"`
}

type AuditEventResponse struct {
	EventID    string         `json:"event_id"`
	Action     string         `json:"action"`
	ResourceID string         `json:"resource_id"`
	Meta       map[string]any `json:"meta"`
	Timestamp  string         `json:"timestamp"`
}

// Create godoc
// @Summary      Record user action
// @Description  Validates and stores audit event in PostgreSQL, then publishes to Kafka
// @Tags         audit
// @Accept       json
// @Produce      json
// @Param        body  body      CreateAuditRequest  true  "Audit event"
// @Success      201   {object}  CreateAuditResponse
// @Failure      400   {string}  string
// @Router       /api/audit [post]
func (h *AuditHandler) Create(w http.ResponseWriter, r *http.Request) {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	var req CreateAuditRequest
	if err := decoder.Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	// Тело должно содержать ровно один JSON-объект: второй Decode обязан
	// вернуть io.EOF (поток закончился). Любой другой результат означает, что
	// после объекта идёт лишний контент (ещё один объект или мусор).
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		http.Error(w, "body must contain a single json object", http.StatusBadRequest)
		return
	}

	event := model.AuditEvent{
		UserID:     req.UserID,
		Action:     req.Action,
		ResourceID: req.ResourceID,
		Meta:       req.Meta,
	}

	savedEvent, err := h.service.Create(r.Context(), event)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(CreateAuditResponse{
		EventID:   savedEvent.EventID,
		Timestamp: savedEvent.CreatedAt.Format(time.RFC3339),
	})
}

// Get godoc
// @Summary      Get audit history
// @Description  Returns paginated audit events with optional filters
// @Tags         audit
// @Produce      json
// @Param        user_id  query  string  false  "User ID"
// @Param        action   query  string  false  "Action type"
// @Param        from     query  string  false  "Start date (YYYY-MM-DD)"
// @Param        to       query  string  false  "End date (YYYY-MM-DD)"
// @Param        page     query  int     false  "Page number"
// @Param        limit    query  int     false  "Page size"
// @Success      200      {array}   AuditEventResponse
// @Failure      400      {string}  string
// @Failure      500      {string}  string
// @Router       /api/audit [get]
func (h *AuditHandler) Get(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()

	filter := model.AuditFilter{
		UserID: query.Get("user_id"),
		Action: query.Get("action"),
		Page:   1,
		Limit:  50,
	}

	if pageStr := query.Get("page"); pageStr != "" {
		if page, err := strconv.Atoi(pageStr); err == nil {
			filter.Page = page
		}
	}

	if limitStr := query.Get("limit"); limitStr != "" {
		if limit, err := strconv.Atoi(limitStr); err == nil {
			filter.Limit = limit
		}
	}

	if fromStr := query.Get("from"); fromStr != "" {
		from, err := time.Parse("2006-01-02", fromStr)
		if err != nil {
			http.Error(w, "invalid from date, use YYYY-MM-DD", http.StatusBadRequest)
			return
		}
		filter.From = &from
	}

	if toStr := query.Get("to"); toStr != "" {
		to, err := time.Parse("2006-01-02", toStr)
		if err != nil {
			http.Error(w, "invalid to date, use YYYY-MM-DD", http.StatusBadRequest)
			return
		}
		endOfDay := to.Add(24*time.Hour - time.Nanosecond)
		filter.To = &endOfDay
	}

	events, err := h.service.Get(r.Context(), filter)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	response := make([]AuditEventResponse, 0, len(events))
	for _, e := range events {
		meta := e.Meta
		if meta == nil {
			meta = map[string]any{}
		}
		response = append(response, AuditEventResponse{
			EventID:    e.EventID,
			Action:     e.Action,
			ResourceID: e.ResourceID,
			Meta:       meta,
			Timestamp:  e.CreatedAt.Format(time.RFC3339),
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}
