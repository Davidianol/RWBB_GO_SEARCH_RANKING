package validator_test

import (
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"RWB_GO_SEARCH_RANKING/intern/validator"
	"testing"
	"time"
)

func validPayload() domain.KafkaPayload {
	return domain.KafkaPayload{
		RequestID:  "req-1",
		UserID:     "user-1",
		Query:      "белые кроссовки",
		OccurredAt: time.Now(),
	}
}

// Валидный payload проходит без ошибок
func TestValidate_ValidPayload(t *testing.T) {
	if err := validator.Validate(validPayload()); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
}

// Пустой request_id отклоняется
func TestValidate_MissingRequestID(t *testing.T) {
	p := validPayload()
	p.RequestID = ""
	if err := validator.Validate(p); err == nil {
		t.Fatal("expected error for empty request_id")
	}
}

// Пустой query отклоняется
func TestValidate_MissingQuery(t *testing.T) {
	p := validPayload()
	p.Query = ""
	if err := validator.Validate(p); err == nil {
		t.Fatal("expected error for empty query")
	}
}

// Query длиннее 200 символов отклоняется
func TestValidate_QueryTooLong(t *testing.T) {
	p := validPayload()
	p.Query = string(make([]rune, 201))
	if err := validator.Validate(p); err == nil {
		t.Fatal("expected error for too long query")
	}
}

// Нет ни user_id, ни device_id, ни ip — отклоняется
func TestValidate_MissingActor(t *testing.T) {
	p := validPayload()
	p.UserID = ""
	p.DeviceID = ""
	p.IP = ""
	if err := validator.Validate(p); err == nil {
		t.Fatal("expected error for missing actor")
	}
}

// Событие старше 5 минут отклоняется
func TestValidate_EventTooOld(t *testing.T) {
	p := validPayload()
	p.OccurredAt = time.Now().Add(-6 * time.Minute)
	if err := validator.Validate(p); err == nil {
		t.Fatal("expected error for old event")
	}
}

// Событие из будущего отклоняется
func TestValidate_EventFromFuture(t *testing.T) {
	p := validPayload()
	p.OccurredAt = time.Now().Add(2 * time.Minute)
	if err := validator.Validate(p); err == nil {
		t.Fatal("expected error for future event")
	}
}

// ActorID выбирается по приоритету: user_id первый
func TestGetActorID_PrefersUserID(t *testing.T) {
	p := domain.KafkaPayload{UserID: "u1", DeviceID: "d1", IP: "1.2.3.4"}
	if got := validator.GetActorID(p); got != "u1" {
		t.Fatalf("expected u1, got %s", got)
	}
}

// Fallback на device_id если нет user_id
func TestGetActorID_FallbackToDeviceID(t *testing.T) {
	p := domain.KafkaPayload{DeviceID: "d1", IP: "1.2.3.4"}
	if got := validator.GetActorID(p); got != "d1" {
		t.Fatalf("expected d1, got %s", got)
	}
}

// Fallback на ip если нет user_id и device_id
func TestGetActorID_FallbackToIP(t *testing.T) {
	p := domain.KafkaPayload{IP: "1.2.3.4"}
	if got := validator.GetActorID(p); got != "1.2.3.4" {
		t.Fatalf("expected 1.2.3.4, got %s", got)
	}
}
