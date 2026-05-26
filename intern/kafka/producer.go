package kafka

import (
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Producer struct {
	client *kgo.Client
	topic  string
}

func NewProducer(brokers []string, topic string) (*Producer, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, err
	}
	return &Producer{client: client, topic: topic}, nil
}

func (p *Producer) Send(ctx context.Context, query, userID string) error {
	payload := domain.KafkaPayload{
		RequestID:  uuid.NewString(),
		UserID:     userID,
		Query:      query,
		OccurredAt: time.Now(),
	}

	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	record := &kgo.Record{
		Topic: p.topic,
		Value: data,
	}

	return p.client.ProduceSync(ctx, record).FirstErr()
}

func (p *Producer) Close() { p.client.Close() }
