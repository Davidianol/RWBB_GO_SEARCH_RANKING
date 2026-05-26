package handler

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func NewRouter(th *TopHandler, slh *StopListHandler) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", th.Health)

	mux.HandleFunc("GET /top", th.GetTop)

	mux.HandleFunc("GET /stop-words", slh.GetStopList)
	mux.HandleFunc("POST /stop-words", slh.AddWord)
	mux.HandleFunc("DELETE /stop-words/{word}", slh.DeleteWord)

	mux.Handle("/metrics", promhttp.Handler())
	return mux
}
