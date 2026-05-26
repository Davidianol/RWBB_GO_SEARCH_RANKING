package validator

import (
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"errors"
	"strings"
	"time"
)

const maxQueryLen = 200
const maxTimeMinutes = 5

func Validate(p domain.KafkaPayload) error {
	if strings.TrimSpace(p.RequestID) == "" {
		return errors.New("missing request_id")
	}
	if strings.TrimSpace(p.Query) == "" {
		return errors.New("missing query")
	}
	if len(p.Query) > maxQueryLen {
		return errors.New("query too long")
	}
	if GetActorID(p) == "" {
		return errors.New("missing actor (need user_id or device_id or ip)")
	}
	now := time.Now()
	duration := now.Sub(p.OccurredAt)
	durationMinutes := duration.Minutes()
	if durationMinutes > float64(maxTimeMinutes) {
		return errors.New("query too old")
	}
	if durationMinutes < float64(0) {
		return errors.New("query in future, how??")
	}
	return nil
}

func GetActorID(p domain.KafkaPayload) string {
	if strings.TrimSpace(p.UserID) != "" {
		return strings.TrimSpace(p.UserID)
	}
	if strings.TrimSpace(p.DeviceID) != "" {
		return strings.TrimSpace(p.DeviceID)
	}
	if strings.TrimSpace(p.IP) != "" {
		return strings.TrimSpace(p.IP)
	}
	return ""
}
