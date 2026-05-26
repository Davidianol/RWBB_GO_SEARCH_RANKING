package aggregator_test

import (
	aggregator "RWB_GO_SEARCH_RANKING/intern/agregator"
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"testing"
	"time"
)

// mock стоп-листа — ничего не банит
type noopBanChecker struct{}

func (n *noopBanChecker) IsBanned(_ string) bool { return false }

// mock стоп-листа — банит всё
type banAllChecker struct{}

func (b *banAllChecker) IsBanned(_ string) bool { return true }

func makeRequest(query, key string) domain.SearchRequest {
	return domain.SearchRequest{
		RequestID:  "req-1",
		ActorID:    "user-1",
		Query:      query,
		Key:        key,
		ReceivedAt: time.Now(),
	}
}

// После добавления события snapshot содержит этот запрос
func TestAggregator_SnapshotContainsAddedEvent(t *testing.T) {
	ch := make(chan domain.SearchRequest, 10)
	agg := aggregator.NewAggregator(ch, &noopBanChecker{})

	ch <- makeRequest("белые кроссовки", "бел кроссовк")
	// даём агрегатору обработать
	time.Sleep(10 * time.Millisecond)
	agg.ProcessOnce() // см. примечание ниже

	items := agg.Snapshot()
	if len(items) == 0 {
		t.Fatal("expected snapshot to contain items")
	}
	if items[0].Query != "белые кроссовки" {
		t.Fatalf("expected 'белые кроссовки', got %s", items[0].Query)
	}
}

// Запрос с бо́льшим count стоит выше в топе
func TestAggregator_SnapshotSortedByCountDesc(t *testing.T) {
	ch := make(chan domain.SearchRequest, 10)
	agg := aggregator.NewAggregator(ch, &noopBanChecker{})

	ch <- makeRequest("iphone", "iphone")
	ch <- makeRequest("белые кроссовки", "бел кроссовк")
	ch <- makeRequest("белые кроссовки", "бел кроссовк")
	agg.ProcessOnce()

	items := agg.Snapshot()
	if len(items) < 2 {
		t.Fatal("expected at least 2 items")
	}
	if items[0].Count <= items[1].Count {
		t.Fatalf("expected descending order, got %d <= %d", items[0].Count, items[1].Count)
	}
}

// Забаненный запрос не попадает в snapshot
func TestAggregator_BannedQueryNotInSnapshot(t *testing.T) {
	ch := make(chan domain.SearchRequest, 10)
	agg := aggregator.NewAggregator(ch, &banAllChecker{})

	ch <- makeRequest("белые кроссовки", "бел кроссовк")
	agg.ProcessOnce()

	items := agg.Snapshot()
	if len(items) != 0 {
		t.Fatalf("expected empty snapshot for banned query, got %d items", len(items))
	}
}

// Пустой агрегатор возвращает пустой snapshot, не nil
func TestAggregator_EmptySnapshotNotNil(t *testing.T) {
	ch := make(chan domain.SearchRequest, 10)
	agg := aggregator.NewAggregator(ch, &noopBanChecker{})
	items := agg.Snapshot()
	if items == nil {
		t.Fatal("expected non-nil snapshot")
	}
}
