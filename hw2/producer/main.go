package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	tickerSeconds = 1
	poisonedRate  = 0.02
)

type event struct {
	EventID    uuid.UUID      `json:"event_id"`
	UserID     string         `json:"user_id"`
	Type       string         `json:"type"`
	Seq        uint64         `json:"seq"`
	ProducedAt time.Time      `json:"produced_at"`
	Payload    map[string]any `json:"payload"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		return fmt.Errorf("KAFKA_BROKERS is required")
	}
	keyMode := os.Getenv("KEY_MODE")
	if keyMode == "" {
		keyMode = "user_id"
	}
	if keyMode != "user_id" && keyMode != "none" {
		return fmt.Errorf("invalid KEY_MODE %q: expected user_id or none", keyMode)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(20*time.Second),
	)
	if err != nil {
		return err
	}
	defer client.Close()

	runID := uuid.NewString()
	users := make([]string, 10)
	for i := range users {
		users[i] = fmt.Sprintf("%s-%d", runID, i+1)
	}
	types := [...]string{"page_view", "add_to_cart", "purchase"}
	ticker := time.NewTicker(tickerSeconds * time.Second)
	defer ticker.Stop()
	log.Printf("producer started run_id=%s key_mode=%s", runID, keyMode)

	for seq := uint64(1); ctx.Err() == nil; seq++ {
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			break
		}

		records := make([]*kgo.Record, 0, len(users))
		for _, user := range users {
			e := event{
				EventID:    uuid.New(),
				UserID:     user,
				Type:       types[rand.IntN(len(types))],
				Seq:        seq,
				ProducedAt: time.Now().UTC(),
				Payload: map[string]any{
					"item_id": rand.IntN(100) + 1,
					"poison":  rand.IntN(99)+1 <= int(poisonedRate*100),
				},
			}
			value, err := json.Marshal(e)
			if err != nil {
				return fmt.Errorf("encode event for %s seq=%d: %w", user, seq, err)
			}
			record := &kgo.Record{Topic: "events", Value: value}
			if keyMode == "user_id" {
				record.Key = []byte(user)
			}
			records = append(records, record)
		}

		results := client.ProduceSync(context.Background(), records...)
		for _, result := range results {
			if result.Err != nil {
				log.Printf("send failed: %v event=%s", result.Err, result.Record.Value)
			}
		}
		if err := results.FirstErr(); err != nil {
			return fmt.Errorf("batch seq=%d failed: %w", seq, err)
		}
	}
	log.Print("producer stopped; no buffered records remain")
	return nil
}
