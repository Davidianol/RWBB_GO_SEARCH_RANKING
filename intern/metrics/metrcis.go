// internal/metrics/metrics.go
package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	// Сколько событий пришло из Kafka
	EventsConsumed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "trends_events_consumed_total",
		Help: "Total Kafka events received",
	})

	// Сколько событий отфильтровал антифрод
	EventsFiltered = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "trends_events_filtered_total",
		Help: "Events dropped by anti-fraud",
	}, []string{"reason"}) // reason: "duplicate_request_id", "duplicate_actor_key"

	// Размер топа прямо сейчас
	TopSize = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "trends_top_size",
		Help: "Current number of unique queries in top",
	})

	// Латентность GET /top
	TopRequestDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "trends_top_request_duration_seconds",
		Help:    "GET /top handler duration",
		Buckets: prometheus.DefBuckets,
	})

	// Размер stop-list
	StopWordsCount = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "trends_stop_words_total",
		Help: "Current number of stop words",
	})
)

func init() {
	prometheus.MustRegister(
		EventsConsumed,
		EventsFiltered,
		TopSize,
		TopRequestDuration,
		StopWordsCount,
	)
}
