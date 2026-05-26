package normalizer_test

import (
	"RWB_GO_SEARCH_RANKING/intern/normalizer"
	"testing"
)

// Строка в нижнем регистре после нормализации
func TestNormalize_LowercasesInput(t *testing.T) {
	key := normalizer.Normalize("БЕЛЫЕ КРОССОВКИ")
	for _, r := range key {
		if r >= 'A' && r <= 'Z' {
			t.Fatalf("expected lowercase, got: %s", key)
		}
	}
}

// Одинаковые запросы в разном регистре дают одинаковый ключ
func TestNormalize_SameKeyForDifferentCase(t *testing.T) {
	a := normalizer.Normalize("Белые Кроссовки")
	b := normalizer.Normalize("белые кроссовки")
	if a != b {
		t.Fatalf("expected equal keys, got %q and %q", a, b)
	}
}

// Лишние пробельные симвволы не влияют на результат
func TestNormalize_TrimsSpaces(t *testing.T) {
	a := normalizer.Normalize(" \t	 белые  	 кроссовки  ")
	b := normalizer.Normalize("белые кроссовки")
	if a != b {
		t.Fatalf("expected equal keys, got %q and %q", a, b)
	}
}

// Пустая строка возвращает пустой ключ
func TestNormalize_EmptyQueryReturnsEmptyKey(t *testing.T) {
	if key := normalizer.Normalize(""); key != "" {
		t.Fatalf("expected empty key, got: %q", key)
	}
}
