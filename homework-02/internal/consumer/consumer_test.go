package consumer

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Fadet/highload-hw2/internal/event"
	"github.com/Fadet/highload-hw2/internal/sink"
)

func TestHandle(t *testing.T) {
	ok := event.Event{EventID: "x", Payload: []byte(`{"poison":false}`), ProducedAt: time.Now()}
	if err := handle(ok, nil); err != nil {
		t.Fatalf("valid event: %v", err)
	}
	poison := ok
	poison.Payload = []byte(`{"poison":true}`)
	for i := 0; i < 3; i++ {
		if err := handle(poison, nil); err == nil {
			t.Fatal("poison event handled successfully")
		}
	}
	decodeErr := errors.New("bad json")
	if err := handle(event.Event{}, decodeErr); !errors.Is(err, decodeErr) {
		t.Fatalf("decode error not propagated: %v", err)
	}
}

type failingDLT struct{}

func (failingDLT) Close() {}
func (failingDLT) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	return kgo.ProduceResults{{Record: rs[0], Err: context.DeadlineExceeded}}
}

func TestCommitPrefixBeforeRetry(t *testing.T) {
	for _, target := range []string{"sink", "dlt"} {
		t.Run(target, func(t *testing.T) {
			abort := make(chan struct{})
			c := &Consumer{
				cfg:     Config{Attempts: 3, Topic: "events"},
				log:     slog.New(slog.DiscardHandler),
				pending: make(map[int32]kgo.EpochOffset),
				dlt:     failingDLT{},
				write: func(_ context.Context, r sink.Record) (sink.Result, error) {
					if r.Offset == 21817 {
						return sink.Result{Inserted: true}, nil
					}
					if target != "sink" || r.Offset != 21818 {
						t.Fatalf("unexpected write at %d", r.Offset)
					}
					return sink.Result{}, context.DeadlineExceeded
				},
			}
			want := kgo.EpochOffset{Epoch: 4, Offset: 21818}
			calls := 0
			c.commit = func(offsets map[int32]kgo.EpochOffset) error {
				calls++
				if len(offsets) != 1 || offsets[0] != want {
					t.Fatalf("unsafe commit: %v", offsets)
				}
				if calls == 1 {
					close(abort)
					return errors.New("coordinator unavailable")
				}
				return nil
			}
			valid := []byte(`{"event_id":"x","user_id":"u","run_id":"test","type":"purchase","seq":1,"produced_at":"2026-01-01T00:00:00Z","payload":{"poison":false}}`)
			second := valid
			if target == "dlt" {
				second = []byte("malformed")
			}
			records := []*kgo.Record{{Offset: 21817, LeaderEpoch: 4, Value: valid}, {Offset: 21818, LeaderEpoch: 5, Value: second}, {Offset: 21819, Value: valid}}
			fetches := kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "events", Partitions: []kgo.FetchPartition{{Records: records}}}}}}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			rewind, err := c.processBatch(ctx, abort, fetches)
			if !errors.Is(err, errAborted) || rewind[0].Offset != 21818 || c.pending[0] != want || c.Stats.CommitFailure.Load() != 1 {
				t.Fatalf("err=%v rewind=%v pending=%v", err, rewind, c.pending)
			}
			c.commitPending(nil)
			c.commitPending(nil)
			if calls != 2 || len(c.pending) != 0 {
				t.Fatalf("calls=%d pending=%v", calls, c.pending)
			}
		})
	}
}
