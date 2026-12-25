package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"homework-2/internal/env"
	"homework-2/internal/event"
)

const maxPrinted = 10

type userStats struct {
	seqs   map[int64]bool
	maxSeq int64
}

func main() {
	fmt.Println(env.String("GITHUB_LOGIN"), time.Now().Format("2006-01-02 15:04:05 MST"))

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	users, inSink, violations, duplicates, err := readSink(ctx, env.String("POSTGRES_DSN"))
	if err != nil {
		log.Fatalf("read sink: %v", err)
	}
	dlt, err := readDLT(ctx, strings.Split(env.String("KAFKA_BROKERS"), ","))
	if err != nil {
		log.Fatalf("read dlt: %v", err)
	}

	var missing []string
	for id, u := range users {
		for seq := int64(1); seq <= u.maxSeq; seq++ {
			if !u.seqs[seq] && !dlt[id][seq] {
				missing = append(missing, fmt.Sprintf("%s seq %d", id, seq))
			}
		}
	}
	inDLT := 0
	for _, seqs := range dlt {
		inDLT += len(seqs)
	}

	fmt.Printf("%-28s %d\n", "users", len(users))
	fmt.Printf("%-28s %d\n", "events in sink", inSink)
	fmt.Printf("%-28s %d\n", "poison events in dlt", inDLT)
	fmt.Printf("%-28s %d\n", "lost events", len(missing))
	fmt.Printf("%-28s %d\n", "duplicates dropped", duplicates)
	fmt.Printf("%-28s %d\n", "order violations", violations)

	for i, m := range missing {
		if i == maxPrinted {
			fmt.Println("...")
			break
		}
		fmt.Println("lost:", m)
	}
	if len(missing) > 0 {
		os.Exit(1)
	}
}

func readSink(ctx context.Context, dsn string) (users map[string]*userStats, total, violations, duplicates int64, err error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	defer conn.Close(ctx)

	if err := conn.QueryRow(ctx, `SELECT coalesce(sum(count), 0)::bigint FROM duplicates`).Scan(&duplicates); err != nil {
		return nil, 0, 0, 0, err
	}

	rows, err := conn.Query(ctx, `SELECT user_id, seq FROM events ORDER BY id`)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	defer rows.Close()

	users = make(map[string]*userStats)
	for rows.Next() {
		var id string
		var seq int64
		if err := rows.Scan(&id, &seq); err != nil {
			return nil, 0, 0, 0, err
		}
		u, ok := users[id]
		if !ok {
			u = &userStats{seqs: make(map[int64]bool)}
			users[id] = u
		}
		if seq < u.maxSeq {
			violations++
		}
		u.seqs[seq] = true
		u.maxSeq = max(u.maxSeq, seq)
		total++
	}
	return users, total, violations, duplicates, rows.Err()
}

func readDLT(ctx context.Context, brokers []string) (map[string]map[int64]bool, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, err
	}
	defer client.Close()

	ends, err := kadm.NewClient(client).ListEndOffsets(ctx, event.TopicDLT)
	if err != nil {
		return nil, err
	}
	if err := ends.Error(); err != nil {
		return nil, err
	}
	partitions := make(map[int32]kgo.Offset)
	remaining := make(map[int32]int64)
	ends.Each(func(o kadm.ListedOffset) {
		if o.Offset > 0 {
			partitions[o.Partition] = kgo.NewOffset().AtStart()
			remaining[o.Partition] = o.Offset
		}
	})
	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{event.TopicDLT: partitions})

	seqs := make(map[string]map[int64]bool)
	for len(remaining) > 0 {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return nil, err
		}
		for _, r := range fetches.Records() {
			if end, ok := remaining[r.Partition]; ok && r.Offset+1 >= end {
				delete(remaining, r.Partition)
			}
			var e event.Event
			if err := json.Unmarshal(r.Value, &e); err != nil {
				return nil, err
			}
			if seqs[e.UserID] == nil {
				seqs[e.UserID] = make(map[int64]bool)
			}
			seqs[e.UserID][e.Seq] = true
		}
	}
	return seqs, nil
}
