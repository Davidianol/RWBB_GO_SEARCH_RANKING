package main

import (
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

var testQueries = []string{
	"белые кроссовки",
	"iPhone 15",
	"белые кроссовки",
	"ноутбук игровой",
	"белые кроссовки",
	"iPhone 15",
	"платье летнее",
	"iPhone 15",
	"наушники беспроводные",
	"белые кроссовки",
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	logger.Info("producer starting")

	client, err := kgo.NewClient(
		kgo.SeedBrokers("localhost:19092"),
	)
	if err != nil {
		logger.Error("failed to create producer", "err", err)
		os.Exit(1)
	}
	defer client.Close()

	ctx := context.Background()
	if err := client.Ping(ctx); err != nil {
		logger.Error("cannot reach broker", "err", err)
		os.Exit(1)
	}
	logger.Info("connected to broker")

	for i, query := range testQueries {
		payload := domain.KafkaPayload{
			RequestID:  uuid.NewString(),
			UserID:     fmt.Sprintf("user-%d", i%3),
			DeviceID:   fmt.Sprintf("device-%d", i%5),
			IP:         "192.0.2.10",
			Query:      query,
			OccurredAt: time.Now(),
		}

		data, err := json.Marshal(payload)
		if err != nil {
			logger.Error("marshal error", "err", err)
			continue
		}

		// таймаут на каждый produce
		produceCtx, cancel := context.WithTimeout(ctx, 5*time.Second)

		logger.Info("producing...", "query", query)
		err = client.ProduceSync(produceCtx, &kgo.Record{
			Topic: "search.events",
			Value: data,
		}).FirstErr()
		cancel()

		if err != nil {
			logger.Error("produce error", "err", err)
			continue
		}

		logger.Info("sent", "query", query, "user", payload.UserID)
		time.Sleep(200 * time.Millisecond)
	}

	logger.Info("done, sent all events")
}
