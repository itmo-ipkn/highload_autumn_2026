package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	dltTopic  = "events.dlt"
	ioTimeout = 30 * time.Second
)

func readDLT(ctx context.Context, brokers []string, users map[string]*userEvents) (int, int, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeResetOffset(kgo.NoResetOffset()))
	if err != nil {
		return 0, 0, err
	}
	defer client.Close()
	starts, ends, err := dltBounds(ctx, kadm.NewClient(client))
	if err != nil {
		return 0, 0, err
	}
	if len(ends) == 0 {
		return 0, 0, nil
	}
	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{dltTopic: starts})

	var valid, invalid int
	for len(ends) != 0 {
		pollCtx, cancel := context.WithTimeout(ctx, ioTimeout)
		fetches := client.PollFetches(pollCtx)
		cancel()
		if err := fetches.Err(); err != nil {
			return 0, 0, err
		}
		fetches.EachPartition(func(part kgo.FetchTopicPartition) {
			end, pending := ends[part.Partition]
			if !pending || len(part.Records) == 0 {
				return
			}
			for _, record := range part.Records {
				if record.Offset >= end {
					break
				}
				var event struct {
					UserID string `json:"user_id"`
					Seq    int64  `json:"seq"`
				}
				if json.Unmarshal(record.Value, &event) != nil || event.UserID == "" || event.Seq <= 0 {
					invalid++
					continue
				}
				user := getUser(users, event.UserID)
				user.dlt = append(user.dlt, event.Seq)
				valid++
			}
			if part.Records[len(part.Records)-1].Offset >= end-1 {
				delete(ends, part.Partition)
				client.PauseFetchPartitions(map[string][]int32{dltTopic: {part.Partition}})
			}
		})
	}
	return valid, invalid, nil
}

func dltBounds(ctx context.Context, admin *kadm.Client) (map[int32]kgo.Offset, map[int32]int64, error) {
	ctx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	latest, err := admin.ListEndOffsets(ctx, dltTopic)
	if err != nil {
		return nil, nil, err
	}
	earliest, err := admin.ListStartOffsets(ctx, dltTopic)
	if err != nil {
		return nil, nil, err
	}
	if len(latest[dltTopic]) == 0 {
		return nil, nil, fmt.Errorf("no partitions found for %s", dltTopic)
	}
	starts := make(map[int32]kgo.Offset)
	ends := make(map[int32]int64)
	for partition, end := range latest[dltTopic] {
		start, ok := earliest.Lookup(dltTopic, partition)
		if !ok || start.Err != nil || end.Err != nil || start.Offset < 0 || end.Offset < start.Offset {
			return nil, nil, fmt.Errorf("invalid offsets for partition %d: start=%+v, end=%+v", partition, start, end)
		}
		if start.Offset < end.Offset {
			starts[partition] = kgo.NewOffset().At(start.Offset)
			ends[partition] = end.Offset
		}
	}
	return starts, ends, nil
}
