package domain

import "time"

// SearchRequest -- Нормализованный поисковой запрос, который идет в агрегатор
type SearchRequest struct {
	RequestID  string
	ActorID    string // user_id -> device_id -> ip (fallbacks)
	Query      string // оригинальный запрос
	Key        string //нормализованный запрос -- ключ
	ReceivedAt time.Time
}

// KafkaPayload -- Контракт JSON payload из брокера
type KafkaPayload struct {
	RequestID  string    `json:"request_id"`
	UserID     string    `json:"user_id"`
	DeviceID   string    `json:"device_id"`
	IP         string    `json:"ip"`
	Query      string    `json:"query"`
	OccurredAt time.Time `json:"occurred_at"`
}

// TopItem - запрос + подсчет его вхождений за 5  минут
type TopItem struct {
	Query string `json:"query"`
	Count int    `json:"count"`
}
