package antifraud_test

import (
	"RWB_GO_SEARCH_RANKING/intern/antifraud"
	"testing"
	"time"
)

// Первый request_id не считается дублем
func TestFilter_FirstRequestIDNotDuplicate(t *testing.T) {
	f := antifraud.NewFilter()
	if f.IsDuplicatedRequestID("req-1") {
		t.Fatal("expected first request_id not to be duplicate")
	}
}

// Повторный request_id считается дублем
func TestFilter_RepeatedRequestIDIsDuplicate(t *testing.T) {
	f := antifraud.NewFilter()
	f.IsDuplicatedRequestID("req-1")
	if !f.IsDuplicatedRequestID("req-1") {
		t.Fatal("expected repeated request_id to be duplicate")
	}
}

// Разные request_id не конфликтуют
func TestFilter_DifferentRequestIDsNotDuplicate(t *testing.T) {
	f := antifraud.NewFilter()
	f.IsDuplicatedRequestID("req-1")
	if f.IsDuplicatedRequestID("req-2") {
		t.Fatal("expected different request_id not to be duplicate")
	}
}

// Первый actor+key не считается дублем
func TestFilter_FirstActorKeyNotDuplicate(t *testing.T) {
	f := antifraud.NewFilter()
	if f.IsDuplicatedActorKey("user-1", "iphone") {
		t.Fatal("expected first actor+key not to be duplicate")
	}
}

// Повторный actor+key в рамках TTL считается дублем
func TestFilter_RepeatedActorKeyIsDuplicate(t *testing.T) {
	f := antifraud.NewFilter()
	f.IsDuplicatedActorKey("user-1", "iphone")
	if !f.IsDuplicatedActorKey("user-1", "iphone") {
		t.Fatal("expected repeated actor+key to be duplicate")
	}
}

// Разные акторы с одним key не конфликтуют
func TestFilter_DifferentActorsSameKeyNotDuplicate(t *testing.T) {
	f := antifraud.NewFilter()
	f.IsDuplicatedActorKey("user-1", "iphone")
	if f.IsDuplicatedActorKey("user-2", "iphone") {
		t.Fatal("expected different actors with same key not to conflict")
	}
}

// Один актор с разными key не конфликтует
func TestFilter_SameActorDifferentKeysNotDuplicate(t *testing.T) {
	f := antifraud.NewFilter()
	f.IsDuplicatedActorKey("user-1", "iphone")
	if f.IsDuplicatedActorKey("user-1", "macbook") {
		t.Fatal("expected same actor with different keys not to conflict")
	}
}

// После истечения TTL request_id перестаёт считаться дублем
func TestFilter_RequestIDExpiredAfterTTL(t *testing.T) {
	antifraud.SetRequestLifeTime(50 * time.Millisecond)
	t.Cleanup(func() { antifraud.SetRequestLifeTime(8 * time.Minute) })

	f := antifraud.NewFilter()
	f.IsDuplicatedRequestID("req-1")
	time.Sleep(70 * time.Millisecond)

	if f.IsDuplicatedRequestID("req-1") {
		t.Fatal("expected request_id to expire after TTL")
	}
}

// После истечения TTL actor+key перестаёт считаться дублем
func TestFilter_ActorKeyExpiredAfterTTL(t *testing.T) {
	antifraud.SetActorQueryLifeTime(50 * time.Millisecond)
	t.Cleanup(func() { antifraud.SetActorQueryLifeTime(1 * time.Minute) })

	f := antifraud.NewFilter()
	f.IsDuplicatedActorKey("user-1", "iphone")
	time.Sleep(70 * time.Millisecond)

	if f.IsDuplicatedActorKey("user-1", "iphone") {
		t.Fatal("expected actor+key to expire after TTL")
	}
}

// До истечения TTL actor+key остаётся дублем
func TestFilter_ActorKeyStillDuplicateBeforeTTL(t *testing.T) {
	antifraud.SetActorQueryLifeTime(200 * time.Millisecond)
	t.Cleanup(func() { antifraud.SetActorQueryLifeTime(1 * time.Minute) })

	f := antifraud.NewFilter()
	f.IsDuplicatedActorKey("user-1", "iphone")
	time.Sleep(50 * time.Millisecond)

	if !f.IsDuplicatedActorKey("user-1", "iphone") {
		t.Fatal("expected actor+key to still be duplicate within TTL")
	}
}
