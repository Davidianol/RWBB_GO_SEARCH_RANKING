package aggregator

import (
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// noopBanChecker -- ничего не банит
type noopBanChecker struct{}

func (n *noopBanChecker) IsBanned(_ string) bool { return false }

// prefilledAggregator -- создаёт агрегатор с N уже заполненными запросами
func prefilledAggregator(n int) *Aggregator {
	ch := make(chan domain.SearchRequest, n)
	agg := NewAggregator(ch, &noopBanChecker{})

	for i := range n {
		ch <- domain.SearchRequest{
			RequestID:  fmt.Sprintf("req-%d", i),
			ActorID:    fmt.Sprintf("user-%d", i%100),
			Query:      fmt.Sprintf("query %d", i%50),
			Key:        fmt.Sprintf("queri %d", i%50),
			ReceivedAt: time.Now(),
		}
	}
	// обрабатываем все события
	agg.ProcessOnce()
	return agg
}

// Бенчмарк Snapshot — имитирует высокочастотный read path GET /top
func BenchmarkAggregator_Snapshot(b *testing.B) {
	agg := prefilledAggregator(1000)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = agg.Snapshot()
		}
	})
}

// Бенчмарк add — имитирует write path из Kafka consumer
func BenchmarkAggregator_Add(b *testing.B) {
	ch := make(chan domain.SearchRequest, b.N+1)
	agg := NewAggregator(ch, &noopBanChecker{})

	reqs := make([]domain.SearchRequest, b.N)
	for i := range b.N {
		reqs[i] = domain.SearchRequest{
			RequestID:  fmt.Sprintf("req-%d", i),
			ActorID:    fmt.Sprintf("user-%d", i%100),
			Query:      fmt.Sprintf("query %d", i%50),
			Key:        fmt.Sprintf("queri %d", i%50),
			ReceivedAt: time.Now(),
		}
	}

	b.ResetTimer()
	for i := range b.N {
		agg.add(reqs[i])
	}
}

// Бенчмарк rebuildSnapshot — насколько дорого пересобирать топ
func BenchmarkAggregator_RebuildSnapshot(b *testing.B) {
	agg := prefilledAggregator(1000)

	b.ResetTimer()
	for range b.N {
		agg.rebuildSnapshotTop()
	}
}

// Бенчмарк конкурентной нагрузки — 50 readers на 1 writer (соотношение из ТЗ)
func BenchmarkAggregator_ConcurrentReadHeavy(b *testing.B) {
	agg := prefilledAggregator(500)

	var ops atomic.Int64

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := ops.Add(1)
		isWriter := id%50 == 0 // каждый 50й — writer, остальные readers

		i := 0
		for pb.Next() {
			if isWriter {
				agg.add(domain.SearchRequest{
					RequestID:  fmt.Sprintf("req-%d-%d", id, i),
					ActorID:    "bench-user",
					Query:      "benchmark query",
					Key:        "benchmark queri",
					ReceivedAt: time.Now(),
				})
			} else {
				_ = agg.Snapshot()
			}
			i++
		}
	})
}
