package kafka

import (
	"RWB_GO_SEARCH_RANKING/intern/antifraud"
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"RWB_GO_SEARCH_RANKING/intern/metrics"
	"RWB_GO_SEARCH_RANKING/intern/normalizer"
	"RWB_GO_SEARCH_RANKING/intern/validator"
	"context"
	"encoding/json"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Consumer struct {
	client    *kgo.Client
	out       chan<- domain.SearchRequest
	logger    *slog.Logger
	antifraud *antifraud.Filter
}

func NewConsumer(brokers []string, topic, group string, out chan<- domain.SearchRequest, logger *slog.Logger) (*Consumer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
	)
	if err != nil {
		return nil, err
	}
	return &Consumer{client: client, out: out, logger: logger, antifraud: antifraud.NewFilter()}, nil
}

func (c *Consumer) Run(ctx context.Context) {
	defer c.client.Close()

	for {
		fetches := c.client.PollFetches(ctx)
		if fetches.IsClientClosed() {
			return
		}

		// Логируем ошибки брокера
		fetches.EachError(func(t string, p int32, err error) {
			c.logger.Error("fetch error", "topic", t, "partition", p, "err", err)
		})

		// Обработка сообщений
		fetches.EachRecord(func(r *kgo.Record) {
			var payload domain.KafkaPayload
			// из json в KafkaPayload
			if err := json.Unmarshal(r.Value, &payload); err != nil {
				c.logger.Warn("invalid json", "err", err)
				return
			}
			// Фиксируем успешное декодирование
			metrics.EventsConsumed.Inc()
			// валидация
			if err := validator.Validate(payload); err != nil {
				c.logger.Warn("payload was rejected", "err", err, "request_id", payload.RequestID)
				return
			}
			// Нормализация (в SearchRequest)
			actorID := validator.GetActorID(payload)
			req := normalizer.ToSearchRequest(payload, actorID)

			// antifraud
			// Дедап по requstID
			if c.antifraud.IsDuplicatedRequestID(req.RequestID) {
				c.logger.Debug("duplicated request_id", "request_id", req.RequestID)
				return
			}
			// Дедап по requst от Actor
			if c.antifraud.IsDuplicatedActorKey(req.ActorID, req.Key) {
				c.logger.Debug("duplicated actor+key", "actor", req.ActorID, "key", req.Key)
				return
			}

			select {
			case c.out <- req:
			case <-ctx.Done():
				return
			}
		})
	}
}
