package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	eventTopic             = "events"
	ioTimeout              = 10 * time.Second
	defaultProcessingDelay = "50"
	maxProcessingAttempts  = 3
)

type event struct {
	EventID string          `json:"event_id"`
	UserID  string          `json:"user_id"`
	Seq     int64           `json:"seq"`
	Payload json.RawMessage `json:"payload"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	pod, err := strconv.Atoi(os.Getenv("CONSUMER_POD"))
	if err != nil || pod < 1 {
		return errors.New("CONSUMER_POD must be a positive integer")
	}
	processingDelayEnv := os.Getenv("PROCESSING_DELAY_MS")
	if processingDelayEnv == "" {
		processingDelayEnv = defaultProcessingDelay
	}
	delay, err := time.ParseDuration(processingDelayEnv + "ms")
	if err != nil || delay < 0 {
		return errors.New("PROCESSING_DELAY_MS must be a non-negative duration in milliseconds")
	}
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		return errors.New("KAFKA_BROKERS is required")
	}

	sink, err := openSink(ctx)
	if err != nil {
		return fmt.Errorf("open SQLite sink: %w", err)
	}
	defer sink.Close()

	waitingForFirstRecord := make(map[int32]bool)
	releasePartitions := func(action string) func(context.Context, *kgo.Client, map[string][]int32) {
		return func(_ context.Context, _ *kgo.Client, assignment map[string][]int32) {
			partitions := assignment[eventTopic]
			if len(partitions) == 0 {
				return
			}
			for _, partition := range partitions {
				delete(waitingForFirstRecord, partition)
			}
			log.Printf("partitions %s pod=%d topic=%s partitions=%v", action, pod, eventTopic, partitions)
		}
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumerGroup("events-processor"),
		kgo.ConsumeTopics(eventTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assignment map[string][]int32) {
			partitions := assignment[eventTopic]
			if len(partitions) == 0 {
				return
			}
			for _, partition := range partitions {
				waitingForFirstRecord[partition] = true
			}
			log.Printf("partitions assigned pod=%d topic=%s partitions=%v", pod, eventTopic, partitions)
		}),
		kgo.OnPartitionsRevoked(releasePartitions("revoked")),
		kgo.OnPartitionsLost(releasePartitions("lost")),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(ioTimeout),
	)
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	log.Printf("consumer started pod=%d group=events-processor delay=%s", pod, delay)

	for ctx.Err() == nil {
		fetches := client.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			break
		}
		for _, fetchErr := range fetches.Errors() {
			log.Printf("fetch failed topic=%s partition=%d: %v", fetchErr.Topic, fetchErr.Partition, fetchErr.Err)
		}
		for _, record := range fetches.Records() {
			if waitingForFirstRecord[record.Partition] {
				log.Printf("first record after assignment pod=%d topic=%s partition=%d offset=%d",
					pod, record.Topic, record.Partition, record.Offset)
				delete(waitingForFirstRecord, record.Partition)
			}
			if err := handle(ctx, client, sink, record, pod, delay); err != nil {
				if errors.Is(err, context.Canceled) && ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("topic=%s partition=%d offset=%d: %w", record.Topic, record.Partition, record.Offset, err)
			}
		}
		client.AllowRebalance()
	}
	return nil
}

func handle(ctx context.Context, client *kgo.Client, sink *sqliteSink, record *kgo.Record, pod int, delay time.Duration) error {
	var processingErr error
	for attempt := 1; attempt <= maxProcessingAttempts; attempt++ {
		var e event
		e, processingErr = process(ctx, record.Value, delay)
		if processingErr == nil {
			if err := sink.save(ctx, e, record, pod); err != nil {
				return fmt.Errorf("save event_id=%s: %w", e.EventID, err)
			}
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Printf("processing failed topic=%s partition=%d offset=%d attempt=%d: %v",
			record.Topic, record.Partition, record.Offset, attempt, processingErr)
	}
	if processingErr != nil {
		if err := sendToDLT(ctx, client, record, processingErr); err != nil {
			return fmt.Errorf("send to events.dlt: %w", err)
		}
	}

	commitCtx, cancel := context.WithTimeout(context.Background(), ioTimeout)
	defer cancel()
	if err := client.CommitRecords(commitCtx, record); err != nil {
		return fmt.Errorf("commit offset: %w", err)
	}
	return nil
}

func process(ctx context.Context, value []byte, delay time.Duration) (event, error) {
	select {
	case <-ctx.Done():
		return event{}, ctx.Err()
	case <-time.After(delay):
	}
	var e event
	if err := json.Unmarshal(value, &e); err != nil {
		return e, fmt.Errorf("decode event: %w", err)
	}
	if e.EventID == "" || e.UserID == "" || e.Seq <= 0 {
		return e, errors.New("event_id, user_id and positive seq are required")
	}
	var marker struct {
		Poison bool `json:"poison"`
	}
	if json.Unmarshal(e.Payload, &marker) == nil && marker.Poison {
		return e, errors.New("payload.poison=true")
	}
	return e, nil
}

func sendToDLT(ctx context.Context, client *kgo.Client, record *kgo.Record, reason error) error {
	deliveryCtx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	return client.ProduceSync(deliveryCtx, &kgo.Record{
		Topic: "events.dlt",
		Key:   record.Key,
		Value: record.Value,
		Headers: []kgo.RecordHeader{
			{Key: "error-reason", Value: []byte(reason.Error())},
			{Key: "source-topic", Value: []byte(record.Topic)},
			{Key: "source-partition", Value: []byte(strconv.FormatInt(int64(record.Partition), 10))},
			{Key: "source-offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
		},
	}).FirstErr()
}
