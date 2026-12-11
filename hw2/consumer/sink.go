package main

import (
	"context"
	"database/sql"

	_ "github.com/mattn/go-sqlite3"
	"github.com/twmb/franz-go/pkg/kgo"
)

type sqliteSink struct{ *sql.DB }

func openSink(ctx context.Context) (*sqliteSink, error) {
	db, err := sql.Open("sqlite3", "file:/data/events.db?_busy_timeout=5000")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS processed_events (
			event_id TEXT NOT NULL PRIMARY KEY,
			user_id TEXT NOT NULL,
			seq INTEGER NOT NULL,
			consumer_pod INTEGER NOT NULL,
			topic TEXT NOT NULL,
			partition INTEGER NOT NULL,
			offset INTEGER NOT NULL
		);
		CREATE TABLE IF NOT EXISTS sink_stats (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			duplicates INTEGER NOT NULL
		);
		INSERT INTO sink_stats (id, duplicates) VALUES (1, 0) ON CONFLICT (id) DO NOTHING;
	`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &sqliteSink{db}, nil
}

func (s *sqliteSink) save(ctx context.Context, e event, record *kgo.Record, pod int) error {
	tx, err := s.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `
		INSERT INTO processed_events (event_id, user_id, seq, consumer_pod, topic, partition, offset)
		VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING
	`, e.EventID, e.UserID, e.Seq, pod, record.Topic, record.Partition, record.Offset)
	if err != nil {
		return err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE sink_stats SET duplicates = duplicates + 1 WHERE id = 1`); err != nil {
			return err
		}
	}
	return tx.Commit()
}
