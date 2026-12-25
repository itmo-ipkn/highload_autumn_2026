package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"

	"homework-2/internal/env"
	"homework-2/internal/event"
)

const flushTimeout = 25 * time.Second

func main() {
	pod := env.String("POD_ID")
	keyMode := env.String("KEY_MODE")
	if keyMode != "user_id" && keyMode != "none" {
		log.Fatalf("unknown KEY_MODE %q", keyMode)
	}
	rate := env.Float("EVENTS_PER_SECOND")
	poisonRate := env.Float("POISON_RATE")
	users := newUsers(pod, env.Int("USERS_PER_POD"))

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(env.String("KAFKA_BROKERS"), ",")...),
		kgo.DefaultProduceTopic(event.Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelWarn, nil)),
	)
	if err != nil {
		log.Fatal(err)
	}

	labels := prometheus.Labels{"pod": pod}
	produced := promauto.NewCounter(prometheus.CounterOpts{
		Name: "events_produced_total", Help: "Events acknowledged by Kafka.", ConstLabels: labels})
	failed := promauto.NewCounter(prometheus.CounterOpts{
		Name: "events_produce_errors_total", Help: "Events that failed to be sent.", ConstLabels: labels})
	promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "events_produce_buffered", Help: "Events waiting for acknowledgement.", ConstLabels: labels},
		func() float64 { return float64(client.BufferedProduceRecords()) })
	http.Handle("/metrics", promhttp.Handler())
	go func() { log.Fatal(http.ListenAndServe(":8080", nil)) }()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	log.Printf("%s started, key mode %s, %g events/s", pod, keyMode, rate)
	ticker := time.NewTicker(time.Duration(float64(time.Second) / rate))
	defer ticker.Stop()

loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
		}

		e := users[rand.IntN(len(users))].next(poisonRate)
		value, err := json.Marshal(e)
		if err != nil {
			log.Fatal(err)
		}
		record := &kgo.Record{Value: value}
		if keyMode == "user_id" {
			record.Key = []byte(e.UserID)
		}
		client.Produce(context.Background(), record, func(_ *kgo.Record, err error) {
			if err != nil {
				failed.Inc()
				log.Printf("send event %s user %s seq %d: %v", e.EventID, e.UserID, e.Seq, err)
				return
			}
			produced.Inc()
		})
	}

	log.Printf("stopping, flushing %d events", client.BufferedProduceRecords())
	flushCtx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	if err := client.Flush(flushCtx); err != nil {
		log.Printf("flush: %v, %d events not sent", err, client.BufferedProduceRecords())
	}
	client.Close()
	log.Print("stopped")
}

type user struct {
	id  string
	seq int64
}

func newUsers(pod string, count int) []*user {
	run := time.Now().Unix()
	users := make([]*user, count)
	for i := range users {
		users[i] = &user{id: fmt.Sprintf("%s-%d-%d", pod, run, i+1)}
	}
	return users
}

func (u *user) next(poisonRate float64) event.Event {
	u.seq++
	return event.Event{
		EventID:    uuid.NewString(),
		UserID:     u.id,
		Type:       event.Types[rand.IntN(len(event.Types))],
		Seq:        u.seq,
		ProducedAt: time.Now().UTC(),
		Payload: event.Payload{
			ItemID: rand.IntN(1000) + 1,
			Poison: rand.Float64() < poisonRate,
		},
	}
}
