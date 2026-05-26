package stoplist_test

import (
	"RWB_GO_SEARCH_RANKING/intern/stoplist"
	"testing"
)

// Добавленное слово обнаруживается в стоп-листе
func TestStopList_AddAndIsBanned(t *testing.T) {
	sl := stoplist.NewStopList()
	sl.Add("белые")
	if !sl.IsBanned("бел кроссовк") {
		t.Fatal("expected 'бел кроссовк' to be banned after adding 'белые'")
	}
}

// Запрос без стоп-слов не банится
func TestStopList_NotBannedWithoutMatch(t *testing.T) {
	sl := stoplist.NewStopList()
	sl.Add("белые")
	if sl.IsBanned("iphone 15") {
		t.Fatal("expected 'iphone 15' not to be banned")
	}
}

// Удалённое слово больше не банит запросы
func TestStopList_RemoveUnbansQuery(t *testing.T) {
	sl := stoplist.NewStopList()
	sl.Add("белые")
	sl.Remove("белые")
	if sl.IsBanned("бел кроссовк") {
		t.Fatal("expected query to be unbanned after removal")
	}
}

// List возвращает все добавленные слова
func TestStopList_ListReturnsAllWords(t *testing.T) {
	sl := stoplist.NewStopList()
	sl.Add("белые")
	sl.Add("купить")
	words := sl.List()
	if len(words) != 2 {
		t.Fatalf("expected 2 words, got %d", len(words))
	}
}

// Пустой стоп-лист не банит ничего
func TestStopList_EmptyStopListBansNothing(t *testing.T) {
	sl := stoplist.NewStopList()
	if sl.IsBanned("белые кроссовки") {
		t.Fatal("expected empty stop list to ban nothing")
	}
}

// Добавление пустой строки игнорируется
func TestStopList_AddEmptyWordIgnored(t *testing.T) {
	sl := stoplist.NewStopList()
	sl.Add("")
	if len(sl.List()) != 0 {
		t.Fatal("expected empty stop list after adding empty word")
	}
}
