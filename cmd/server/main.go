package main

import (
	aggregator "RWB_GO_SEARCH_RANKING/intern/agregator"
	"RWB_GO_SEARCH_RANKING/intern/domain"
	"RWB_GO_SEARCH_RANKING/intern/handler"
	"RWB_GO_SEARCH_RANKING/intern/kafka"
	"RWB_GO_SEARCH_RANKING/intern/server"
	"RWB_GO_SEARCH_RANKING/intern/stoplist"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	brokers := strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ",")
	topic := getEnv("KAFKA_TOPIC", "search.events")
	group := getEnv("KAFKA_GROUP", "trends-consumer-group")
	addr := getEnv("HTTP_ADDR", ":8080")

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	events := make(chan domain.SearchRequest, 1000)

	consumer, err := kafka.NewConsumer(
		brokers,
		topic,
		group,
		events,
		logger,
	)
	if err != nil {
		logger.Error("failed to create consumer", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go consumer.Run(ctx)

	stopList := stoplist.NewStopList()
	agg := aggregator.NewAggregator(events, stopList)
	go agg.Run(ctx)

	// Запускаем сервер на порту 8080
	topHandler := handler.NewHandler(agg)
	stopListHandler := handler.NewStopListHandler(stopList)
	mux := handler.NewRouter(topHandler, stopListHandler)
	srv := server.NewServer(addr, mux, logger)

	go func() {
		if err = srv.Run(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server error", "err", err)
		}
	}()

	<-ctx.Done()

	// graceful shutdown, даем 5 секунд на завершение
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err = srv.Shutdown(ctx); err != nil {
		logger.Error("shutdown error", "err", err)
	}

	logger.Info("Server ended successfully")
}
