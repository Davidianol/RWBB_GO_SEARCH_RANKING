package stoplist

import (
	"RWB_GO_SEARCH_RANKING/intern/normalizer"
	"strings"
	"sync"
)

// StopList -- потокобезопасное хранилище стоп-слов.
// Слова хранятся в нормализованном виде (как слова в normalizedQuery(key))
type StopList struct {
	mu    sync.RWMutex
	words map[string]struct{}
}

func NewStopList() *StopList {
	return &StopList{
		words: make(map[string]struct{}),
	}
}

// Add -- нормализует и добавляет слово в стоп-лист
func (s *StopList) Add(word string) {
	key := normalizer.Normalize(word)
	if key == "" {
		return
	}
	s.mu.Lock()
	s.words[key] = struct{}{}
	s.mu.Unlock()
}

// Remove -- удаляет слово из стоп-листа
func (s *StopList) Remove(word string) {
	key := normalizer.Normalize(word)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.words, key)
}

// IsBanned -- возвращает true если хоть один токен query имеет забаненное слово
func (s *StopList) IsBanned(normalizedQuery string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, token := range splitInTokens(normalizedQuery) {
		if _, ok := s.words[token]; ok {
			return true
		}
	}
	return false
}

// List -- возвращает все стоп-слова (в нормализованном виде).
func (s *StopList) List() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]string, 0, len(s.words))
	for w := range s.words {
		result = append(result, w)
	}
	return result
}

func splitInTokens(key string) []string {
	return strings.Fields(key)
}
