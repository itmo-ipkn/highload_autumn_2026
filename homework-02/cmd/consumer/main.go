package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Fadet/highload-hw2/internal/consumer"
	"github.com/Fadet/highload-hw2/internal/envcfg"
	"github.com/Fadet/highload-hw2/internal/kafkalog"
	"github.com/Fadet/highload-hw2/internal/sink"
)

func main() {
	r := envcfg.New(nil)
	level := slog.LevelInfo
	if r.String("LOG_LEVEL", "info") == "debug" {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	cfg := consumer.Config{
		Pod:             r.Required("CONSUMER_POD"),
		Brokers:         envcfg.SplitList(r.String("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092")),
		Topic:           r.String("EVENTS_TOPIC", "events"),
		DLTTopic:        r.String("DLT_TOPIC", "events.dlt"),
		Attempts:        r.Int("PROCESSING_ATTEMPTS", 3),
		Group:           r.String("CONSUMER_GROUP", "events-processor"),
		ProcessingDelay: time.Duration(r.Int("PROCESSING_DELAY_MS", 20)) * time.Millisecond,
		MaxPollRecords:  r.Int("MAX_POLL_RECORDS", 50),
		SessionTimeout:  time.Duration(r.Int("SESSION_TIMEOUT_MS", 10000)) * time.Millisecond,
		CommitTimeout:   10 * time.Second,
	}
	dsn := r.Required("SINK_DSN")
	clientLevel, err := kafkalog.ParseLevel(r.String("KAFKA_CLIENT_LOG_LEVEL", "warn"))
	r.Add(err)
	cfg.ClientLogLevel = clientLevel
	if cfg.ProcessingDelay < 0 {
		r.Add(errors.New("PROCESSING_DELAY_MS: must be >= 0"))
	}
	if cfg.Attempts < 1 {
		r.Add(errors.New("PROCESSING_ATTEMPTS: must be >= 1"))
	}
	if cfg.MaxPollRecords < 1 {
		r.Add(errors.New("MAX_POLL_RECORDS: must be >= 1"))
	}
	if err := r.Err(); err != nil {
		log.Error("invalid configuration", "err", err)
		os.Exit(2)
	}
	log = log.With("pod", cfg.Pod)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	store, err := sink.Open(ctx, dsn, 4)
	if err != nil {
		log.Error("open sink", "err", err)
		os.Exit(1)
	}
	defer store.Close()

	c, err := consumer.New(cfg, log, store)
	if err != nil {
		log.Error("create consumer", "err", err)
		os.Exit(1)
	}
	log.Info("consumer starting", "group", cfg.Group, "topic", cfg.Topic, "dlt_topic", cfg.DLTTopic,
		"attempts", cfg.Attempts, "brokers", cfg.Brokers,
		"processing_delay", cfg.ProcessingDelay, "max_poll_records", cfg.MaxPollRecords,
		"session_timeout", cfg.SessionTimeout)

	runErr := c.Run(ctx)
	c.Summary()
	if runErr != nil {
		log.Error("consumer stopped with error", "err", runErr)
		os.Exit(1)
	}
	log.Info("consumer stopped")
}
