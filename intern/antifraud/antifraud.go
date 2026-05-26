package antifraud

import (
	"RWB_GO_SEARCH_RANKING/intern/metrics"
	"sync"
	"time"
)

// не const для тестов
var (
	requestLifeTime    = 8 * time.Minute // чуть больше окна агрегации (5 минут)
	actorQueryLifeTime = 1 * time.Minute // dedup actor+key за минуту
	cleanupEveryTime   = 2 * time.Minute // как часто чистим старые записи
)

// Filter -- потокобезопасный фильтр
type Filter struct {
	mu         sync.Mutex
	requestIDs map[string]time.Time // request_id -> expiry
	actorKeys  map[string]time.Time // "actorID|key" -> expiry
}

func NewFilter() *Filter {
	f := &Filter{
		requestIDs: make(map[string]time.Time),
		actorKeys:  make(map[string]time.Time),
	}
	go f.cleaner()
	return f
}

// IsDuplicatedRequestID -- возвращает True, если между одинаковыми запросами прошло меньше requestLifeTime
func (f *Filter) IsDuplicatedRequestID(requestID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	now := time.Now()
	if entry, ok := f.requestIDs[requestID]; ok && entry.After(now) {
		// Считаем отброшенные события по request_id
		metrics.EventsFiltered.WithLabelValues("duplicate_request_id").Inc()
		return true //дубль
	}
	f.requestIDs[requestID] = now.Add(requestLifeTime)
	return false
}

// IsDuplicatedActorKey -- возвращает True, если Actor отправлял один и тот же запрос меньше, чем за actorLifeTime
func (f *Filter) IsDuplicatedActorKey(actorID, key string) bool {

	f.mu.Lock()
	defer f.mu.Unlock()

	now := time.Now()
	actorKey := actorID + "|" + key
	if entry, ok := f.actorKeys[actorKey]; ok && entry.After(now) {
		// Считаем отброшенные события по ActorID + Key
		metrics.EventsFiltered.WithLabelValues("duplicate_actor_key").Inc()
		return true
	}
	f.actorKeys[actorKey] = now.Add(actorQueryLifeTime)
	return false
}

// cleanupLoop -- удаляет устаревшие данные раз в cleanupEveryTime минут
func (f *Filter) cleaner() {
	ticker := time.NewTicker(cleanupEveryTime)
	defer ticker.Stop()

	for range ticker.C {
		f.cleanup()
	}
}

// cleanup -- удаляет устаревшие записи в фильтре
func (f *Filter) cleanup() {
	f.mu.Lock()
	defer f.mu.Unlock()

	now := time.Now()
	// В requestIDs
	for k, entry := range f.requestIDs {
		if entry.Before(now) {
			delete(f.requestIDs, k)
		}
	}
	// В actorKeys
	for k, entry := range f.actorKeys {
		if entry.Before(now) {
			delete(f.actorKeys, k)
		}
	}
}
