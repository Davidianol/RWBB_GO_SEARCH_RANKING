package aggregator

import (
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"RWB_GO_SEARCH_RANKING/intern/metrics"
	"context"
	"sort"
	"sync/atomic"
	"time"
)

const (
	windowSize        = 300             // сколько бакетов (1 бакет = 1 секунда, получается 5 минут)
	snapshotEveryTime = 1 * time.Second // как часто пересобираем топ
)

// bucket -- секундый бакет (раз в секунду меняется бакет, все запросы за пройденную секунду отправляются в бакет)
type bucket struct {
	second   int64             // unix-секунда бакета
	counts   map[string]int    // key -> count
	displays map[string]string // key -> query (оригинальный)
}

func newBucket() bucket {
	return bucket{
		counts:   make(map[string]int),
		displays: make(map[string]string),
	}
}

// BanChecker -- интерфейс стоп-листа для агрегатора
type BanChecker interface {
	IsBanned(normalizedKey string) bool
}

// Aggregator - агрегирует данные, не потокобезопасный.
// Все изменения происходят только в одной горутине Run.
type Aggregator struct {
	in           <-chan domain.SearchRequest
	buckets      [windowSize]bucket
	globalCounts map[string]int                   // key -> суммарный count за 5 минут
	displays     map[string]string                // key -> display query
	snapshotTop  atomic.Pointer[[]domain.TopItem] // HTTP-хендлером без lock читает топ за 5 минут здесь, атомарный
	stopList     BanChecker
}

func NewAggregator(in <-chan domain.SearchRequest, slp BanChecker) *Aggregator {
	a := &Aggregator{
		in:           in,
		globalCounts: make(map[string]int),
		displays:     make(map[string]string),
		stopList:     slp,
	}
	for i := range a.buckets {
		a.buckets[i] = newBucket()
	}
	// чтобы HTTP-хендлер не получил nil
	empty := []domain.TopItem{}
	a.snapshotTop.Store(&empty)
	return a
}

// Run -- владеет всеми mutable states один и ими же управляет, мьютекстов не имеет.
func (a *Aggregator) Run(ctx context.Context) {
	ticker := time.NewTicker(snapshotEveryTime)
	defer ticker.Stop()

	for {
		select {
		case req := <-a.in:
			a.add(req)
		case <-ticker.C:
			a.clearExpired()       // очистка устаревших бакетов
			a.rebuildSnapshotTop() // постройка immutable top
		case <-ctx.Done():
			return
		}
	}
}

// Snapshot -- возвращает текущий immutable топ-N
func (a *Aggregator) Snapshot() []domain.TopItem {
	return *a.snapshotTop.Load()
}

// add -- добавляет событие в ring buffer и globalCounts.
func (a *Aggregator) add(req domain.SearchRequest) {
	now := req.ReceivedAt.Unix()
	id := int(now % windowSize) // в какой буфер суем
	b := &a.buckets[id]

	// бакет устарел -- вычитаем его из globalCounts и очищаем
	if b.second != now {
		a.flushBucket(b, now)
	}

	// Инкреминтиурем запрос в бакет
	b.counts[req.Key]++

	// Инкреминтиурем завпрос в globalCounts
	a.globalCounts[req.Key]++

	// запоминаем первый вариант
	if _, exists := a.displays[req.Key]; !exists {
		a.displays[req.Key] = req.Query
	}
}

// flushBucket -- вычитает из globalCounts истекшие запросы бакета, потом очищает сам бакет
func (a *Aggregator) flushBucket(b *bucket, newSecond int64) {
	for key, count := range b.counts {
		a.globalCounts[key] -= count
		if a.globalCounts[key] <= 0 {
			delete(a.globalCounts, key)
			delete(a.displays, key)
		}
	}
	clear(b.counts)
	clear(b.displays)
	b.second = newSecond
}

// rebuildSnapshotTop -- строит новый immutable []TopItem, потом атомарно заменяет snapshot
func (a *Aggregator) rebuildSnapshotTop() {
	items := make([]domain.TopItem, 0, len(a.globalCounts))
	for key, count := range a.globalCounts {
		// Проверяем, есть ли стоп-слова в запросе, скипаем с ними
		if a.stopList.IsBanned(key) {
			continue
		}
		items = append(items, domain.TopItem{
			Query: a.displays[key],
			Count: count,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].Count > items[j].Count
	})
	a.snapshotTop.Store(&items)

	// Учитываем кол-во элементов для снэпшотов
	metrics.TopSize.Set(float64(len(items)))
}

// clearExpired -- вычищает бакеты старше 5 минут
func (a *Aggregator) clearExpired() {
	now := time.Now().Unix()
	for i := range a.buckets {
		b := &a.buckets[i]
		if b.second == 0 {
			continue // бакет не использовали
		}
		if now-b.second >= windowSize {
			a.flushBucket(b, 0)
		}
	}
}
