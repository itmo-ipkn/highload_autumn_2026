package sink

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Fadet/highload-hw2/internal/event"
)

type Record struct {
	Event     event.Event
	Pod       string
	Topic     string
	Partition int32
	Offset    int64
}

type Result struct {
	Inserted    bool
	UserOrd     int64
	OutOfOrder  bool
	SameContent bool
}

type Store struct {
	pool *pgxpool.Pool
}

func Open(ctx context.Context, dsn string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse sink dsn: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect sink: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Pool() *pgxpool.Pool { return s.pool }

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) Close() { s.pool.Close() }

const lockUser = `
INSERT INTO user_progress (user_id, run_id, last_ord, max_seq)
VALUES ($1, $2, 0, 0)
ON CONFLICT (user_id) DO UPDATE SET last_ord = user_progress.last_ord
RETURNING last_ord, max_seq`

const insertEvent = `
INSERT INTO events_sink (
    event_id, run_id, user_id, seq, type, produced_at, payload,
    consumer_pod, topic, kafka_partition, kafka_offset, user_ord, max_seq_before)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT (event_id) DO NOTHING
RETURNING out_of_order`

const advanceUser = `
UPDATE user_progress
SET last_ord = $2, max_seq = GREATEST(max_seq, $3)
WHERE user_id = $1`

const recordDuplicate = `
INSERT INTO duplicate_attempts (
    event_id, run_id, user_id, seq, same_content,
    consumer_pod, topic, kafka_partition, kafka_offset)
SELECT $1, $2, $3, $4, (e.user_id = $3 AND e.seq = $4), $5, $6, $7, $8
FROM events_sink e
WHERE e.event_id = $1
RETURNING same_content`

func (s *Store) Write(ctx context.Context, r Record) (Result, error) {
	e := r.Event
	var res Result
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		res = Result{}
		var lastOrd, maxSeq int64
		if err := tx.QueryRow(ctx, lockUser, e.UserID, e.RunID).Scan(&lastOrd, &maxSeq); err != nil {
			return fmt.Errorf("lock user_progress: %w", err)
		}

		ord := lastOrd + 1
		err := tx.QueryRow(ctx, insertEvent,
			e.EventID, e.RunID, e.UserID, e.Seq, string(e.Type), e.ProducedAt, string(e.Payload),
			r.Pod, r.Topic, r.Partition, r.Offset, ord, maxSeq,
		).Scan(&res.OutOfOrder)
		switch {
		case err == nil:
			if _, err := tx.Exec(ctx, advanceUser, e.UserID, ord, e.Seq); err != nil {
				return fmt.Errorf("advance user_progress: %w", err)
			}
			res.Inserted, res.UserOrd, res.SameContent = true, ord, true
			return nil
		case errors.Is(err, pgx.ErrNoRows):
			if err := tx.QueryRow(ctx, recordDuplicate,
				e.EventID, e.RunID, e.UserID, e.Seq, r.Pod, r.Topic, r.Partition, r.Offset,
			).Scan(&res.SameContent); err != nil {
				return fmt.Errorf("record duplicate attempt: %w", err)
			}
			return nil
		default:
			return fmt.Errorf("insert event: %w", err)
		}
	})
	if err != nil {
		return Result{}, err
	}
	return res, nil
}
