package main

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type userEvents struct {
	sink []int64
	dlt  []int64
}

func main() {
	login := strings.TrimSpace(os.Getenv("GITHUB_LOGIN"))
	if login == "" {
		fmt.Fprintln(os.Stderr, "GITHUB_LOGIN is required")
		os.Exit(2)
	}
	fmt.Printf("%s %s\n", login, time.Now().Format(time.RFC3339))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	failed, err := verify(ctx, os.Getenv("KAFKA_BROKERS"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "verify: %v\n", err)
		os.Exit(2)
	}
	if failed {
		os.Exit(1)
	}
}

func verify(ctx context.Context, brokers string) (bool, error) {
	if brokers == "" {
		return false, fmt.Errorf("KAFKA_BROKERS is required")
	}
	users, duplicates, err := readSink(ctx)
	if err != nil {
		return false, fmt.Errorf("read SQLite sink: %w", err)
	}
	validDLT, invalidDLT, err := readDLT(ctx, strings.Split(brokers, ","), users)
	if err != nil {
		return false, fmt.Errorf("read events.dlt: %w", err)
	}

	var missing, inversions uint64
	for _, userID := range slices.Sorted(maps.Keys(users)) {
		user := users[userID]
		sequences := append(slices.Clone(user.sink), user.dlt...)
		gaps, count := findGaps(sequences)
		outOfOrder := countInversions(user.sink, make([]int64, len(user.sink)))
		missing += count
		inversions += outOfOrder
		fmt.Printf("user_id=%s missing_seq=%s order_violations=%d\n", userID, gaps, outOfOrder)
	}
	fmt.Printf("users=%d missing_sequences=%d duplicates_discarded=%d order_violations=%d\n", len(users), missing, duplicates, inversions)
	fmt.Printf("dlt_with_sequence=%d dlt_without_sequence=%d\n", validDLT, invalidDLT)
	return missing != 0 || inversions != 0, nil
}

func readSink(ctx context.Context) (map[string]*userEvents, int64, error) {
	db, err := sql.Open("sqlite3", "file:/data/events.db?mode=ro&_busy_timeout=5000")
	if err != nil {
		return nil, 0, err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	var duplicates int64
	if err := tx.QueryRowContext(ctx, `SELECT duplicates FROM sink_stats WHERE id = 1`).Scan(&duplicates); err != nil {
		return nil, 0, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT user_id, seq FROM processed_events ORDER BY rowid`)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	users := make(map[string]*userEvents)
	for rows.Next() {
		var userID string
		var seq int64
		if err := rows.Scan(&userID, &seq); err != nil {
			return nil, 0, err
		}
		if userID == "" || seq <= 0 {
			return nil, 0, fmt.Errorf("invalid event sequence user_id=%q seq=%d", userID, seq)
		}
		user := getUser(users, userID)
		user.sink = append(user.sink, seq)
	}
	return users, duplicates, rows.Err()
}

func getUser(users map[string]*userEvents, userID string) *userEvents {
	if users[userID] == nil {
		users[userID] = &userEvents{}
	}
	return users[userID]
}
