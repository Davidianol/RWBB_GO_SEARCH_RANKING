package normalizer

import (
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"strings"
	"time"

	"github.com/kljensen/snowball"
)

func Normalize(query string) string {
	text := strings.ToLower(query)
	text = strings.TrimSpace(text)

	tokens := strings.Fields(text)

	for i, t := range tokens {
		if stemmed, err := snowball.Stem(t, "russian", true); err == nil && stemmed != "" {
			tokens[i] = stemmed
		} else if stemmed, err = snowball.Stem(t, "english", true); err == nil && stemmed != "" {
			tokens[i] = stemmed
		}
	}

	return strings.Join(tokens, " ")
}

func ToSearchRequest(p domain.KafkaPayload, actorID string) domain.SearchRequest {
	return domain.SearchRequest{
		RequestID:  p.RequestID,
		ActorID:    actorID,
		Query:      strings.TrimSpace(p.Query),
		Key:        Normalize(p.Query),
		ReceivedAt: time.Now(),
	}
}
