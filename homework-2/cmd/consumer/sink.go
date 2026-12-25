package main

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"homework-2/internal/event"
)

const saveQuery = `
WITH inserted AS (
	INSERT INTO events (event_id, user_id, seq, pod_id, topic, partition, record_offset)
	VALUES ($1, $2, $3, $4, $5, $6, $7)
	ON CONFLICT (event_id) DO NOTHING
	RETURNING 1
)
INSERT INTO duplicates (pod_id, count)
SELECT $4, 1 WHERE NOT EXISTS (SELECT 1 FROM inserted)
ON CONFLICT (pod_id) DO UPDATE SET count = duplicates.count + 1`

type sink struct {
	pool *pgxpool.Pool
	pod  string
}

func (s *sink) save(ctx context.Context, e event.Event, r *kgo.Record) (duplicate bool, err error) {
	tag, err := s.pool.Exec(ctx, saveQuery, e.EventID, e.UserID, e.Seq, s.pod, r.Topic, r.Partition, r.Offset)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}
