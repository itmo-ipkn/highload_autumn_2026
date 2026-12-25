package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"homework-2/internal/event"
)

const (
	maxAttempts    = 3
	maxPollRecords = 100
	pollTimeout    = time.Second
	retryDelay     = time.Second
)

var errPoison = errors.New("poison event")

type consumer struct {
	client         *kgo.Client
	sink           *sink
	metrics        *metrics
	delay          time.Duration
	commitInterval time.Duration

	lastCommit time.Time
	processed  map[int32]kgo.EpochOffset
	started    map[int32]bool
}

func (c *consumer) run(ctx context.Context) {
	for ctx.Err() == nil {
		pollCtx, cancel := context.WithTimeout(ctx, pollTimeout)
		fetches := c.client.PollRecords(pollCtx, maxPollRecords)
		cancel()

		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				log.Printf("fetch %s/%d: %v", topic, partition, err)
			}
		})
		for _, r := range fetches.Records() {
			if err := c.handle(ctx, r); err != nil {
				break
			}
			c.processed[r.Partition] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset + 1}
		}
		if time.Since(c.lastCommit) >= c.commitInterval {
			c.commit()
		}
		c.client.AllowRebalance()
	}
}

func (c *consumer) handle(ctx context.Context, r *kgo.Record) error {
	if !c.started[r.Partition] {
		c.started[r.Partition] = true
		log.Printf("partition %d: processing from offset %d", r.Partition, r.Offset)
	}

	var err error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		var e event.Event
		if e, err = c.process(r); err == nil {
			return c.save(ctx, e, r)
		}
		log.Printf("partition %d offset %d attempt %d: %v", r.Partition, r.Offset, attempt, err)
	}
	return c.sendToDLT(ctx, r, err)
}

func (c *consumer) process(r *kgo.Record) (event.Event, error) {
	time.Sleep(c.delay)

	var e event.Event
	if err := json.Unmarshal(r.Value, &e); err != nil {
		return e, err
	}
	if e.Payload.Poison {
		return e, errPoison
	}
	return e, nil
}

func (c *consumer) save(ctx context.Context, e event.Event, r *kgo.Record) error {
	for {
		duplicate, err := c.sink.save(ctx, e, r)
		if err == nil {
			if duplicate {
				c.metrics.duplicates.Inc()
			} else {
				c.metrics.processed.WithLabelValues(strconv.Itoa(int(r.Partition))).Inc()
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Printf("save event %s: %v", e.EventID, err)
		time.Sleep(retryDelay)
	}
}

func (c *consumer) sendToDLT(ctx context.Context, r *kgo.Record, cause error) error {
	record := &kgo.Record{
		Topic: event.TopicDLT,
		Key:   r.Key,
		Value: r.Value,
		Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(cause.Error())},
			{Key: "original_topic", Value: []byte(r.Topic)},
			{Key: "original_partition", Value: []byte(strconv.Itoa(int(r.Partition)))},
			{Key: "original_offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
		},
	}
	for {
		err := c.client.ProduceSync(ctx, record).FirstErr()
		if err == nil {
			c.metrics.dlt.Inc()
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Printf("send to dlt: %v", err)
		time.Sleep(retryDelay)
	}
}

func (c *consumer) commit() {
	c.lastCommit = time.Now()
	if len(c.processed) == 0 {
		return
	}
	offsets := map[string]map[int32]kgo.EpochOffset{event.Topic: c.processed}
	c.client.CommitOffsetsSync(context.Background(), offsets,
		func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
			if err != nil {
				log.Printf("commit: %v", err)
				return
			}
			for _, t := range resp.Topics {
				for _, p := range t.Partitions {
					if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
						log.Printf("commit partition %d: %v", p.Partition, err)
						continue
					}
					delete(c.processed, p.Partition)
				}
			}
		})
}

func (c *consumer) onAssigned(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	log.Printf("assigned partitions %v", partitions[event.Topic])
	for _, p := range partitions[event.Topic] {
		c.metrics.assigned.WithLabelValues(strconv.Itoa(int(p))).Set(1)
	}
}

func (c *consumer) onRevoked(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	log.Printf("revoked partitions %v, committing %v", partitions[event.Topic], c.processed)
	c.commit()
	c.forget(partitions[event.Topic])
}

func (c *consumer) onLost(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	log.Printf("lost partitions %v", partitions[event.Topic])
	c.forget(partitions[event.Topic])
}

func (c *consumer) forget(partitions []int32) {
	for _, p := range partitions {
		delete(c.processed, p)
		delete(c.started, p)
		c.metrics.assigned.DeleteLabelValues(strconv.Itoa(int(p)))
	}
}
