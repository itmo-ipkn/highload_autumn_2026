package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"

	"homework-2/internal/env"
	"homework-2/internal/event"
)

const (
	group          = "events-processor"
	sessionTimeout = 10 * time.Second
)

func main() {
	pod := env.String("POD_ID")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	pool, err := pgxpool.New(ctx, env.String("POSTGRES_DSN"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	c := &consumer{
		sink:           &sink{pool: pool, pod: pod},
		metrics:        newMetrics(pod),
		delay:          env.Millis("PROCESSING_DELAY_MS"),
		commitInterval: env.Millis("COMMIT_INTERVAL_MS"),
		lastCommit:     time.Now(),
		processed:      make(map[int32]kgo.EpochOffset),
		started:        make(map[int32]bool),
	}
	c.client, err = kgo.NewClient(
		kgo.SeedBrokers(strings.Split(env.String("KAFKA_BROKERS"), ",")...),
		kgo.ClientID(pod),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(event.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.SessionTimeout(sessionTimeout),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(c.onAssigned),
		kgo.OnPartitionsRevoked(c.onRevoked),
		kgo.OnPartitionsLost(c.onLost),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelWarn, nil)),
	)
	if err != nil {
		log.Fatal(err)
	}

	http.Handle("/metrics", promhttp.Handler())
	go func() { log.Fatal(http.ListenAndServe(":8080", nil)) }()

	log.Printf("%s started", pod)
	c.run(ctx)
	c.client.CloseAllowingRebalance()
	log.Print("stopped")
}
