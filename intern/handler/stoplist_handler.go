package handler

import (
	"encoding/json"
	"net/http"
)

// StopListProvider -- интерфейс стоп-листа для хендлера (для тестов удобно)
type StopListProvider interface {
	Add(word string)
	Remove(word string)
	List() []string
}

type StopListHandler struct {
	slp StopListProvider
}

func NewStopListHandler(slp StopListProvider) *StopListHandler {
	return &StopListHandler{slp: slp}
}

type stopListResponse struct {
	Words []string `json:"words"`
}

type addWordRequest struct {
	Word string `json:"word"`
}

// GetStopList -- GET /stop-words
func (h *StopListHandler) GetStopList(w http.ResponseWriter, r *http.Request) {
	words := h.slp.List()
	if words == nil {
		words = []string{}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stopListResponse{Words: words})
}

// AddWord -- POST /stop-words  body: {"word": "..."}
func (h *StopListHandler) AddWord(w http.ResponseWriter, r *http.Request) {
	var req addWordRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Word == "" {
		http.Error(w, `{"error":"invalid body, need {\"word\":\"...\"}"}`, http.StatusBadRequest)
		return
	}
	h.slp.Add(req.Word)
	w.WriteHeader(http.StatusNoContent)
}

// DeleteWord -- DELETE /stop-words/{word}
func (h *StopListHandler) DeleteWord(w http.ResponseWriter, r *http.Request) {
	word := r.PathValue("word")
	if word == "" {
		http.Error(w, `{"error":"missing word"}`, http.StatusBadRequest)
		return
	}
	h.slp.Remove(word)
	w.WriteHeader(http.StatusNoContent)
}
