package handler

import (
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"RWB_GO_SEARCH_RANKING/intern/metrics"
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	defaultTopLimit = 10
	maxTopLimit     = 100
)

type TopProvider interface {
	Snapshot() []domain.TopItem
}

type TopHandler struct {
	top TopProvider
}

func NewHandler(top TopProvider) *TopHandler {
	return &TopHandler{top: top}
}

type topResponse struct {
	Items []domain.TopItem `json:"items"`
}

func (h *TopHandler) GetTop(w http.ResponseWriter, r *http.Request) {
	// детектим, сколько занимает время на получение ответа
	timer := prometheus.NewTimer(metrics.TopRequestDuration)
	defer timer.ObserveDuration()
	limit := defaultTopLimit

	//  Если ..../top?limit=N, то топ N
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			http.Error(w, `{"error":"invalid limit"}`, http.StatusBadRequest)
			return
		}
		// N <= maxTopLimit
		if n > maxTopLimit {
			n = maxTopLimit
		}
		limit = n
	}

	items := h.top.Snapshot()
	if limit > len(items) {
		limit = len(items)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(topResponse{Items: items[:limit]})
}

func (h *TopHandler) Health(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
}
