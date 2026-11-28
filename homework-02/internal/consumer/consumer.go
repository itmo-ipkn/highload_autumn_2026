package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/Fadet/highload-hw2/internal/event"
	"github.com/Fadet/highload-hw2/internal/sink"
)

type Config struct {
	Pod             string
	Brokers         []string
	Topic           string
	Group           string
	ProcessingDelay time.Duration
	MaxPollRecords  int
	SessionTimeout  time.Duration
	CommitTimeout   time.Duration
}

type Stats struct {
	Processed     atomic.Int64
	Inserted      atomic.Int64
	Duplicates    atomic.Int64
	OutOfOrder    atomic.Int64
	SinkRetries   atomic.Int64
	Commits       atomic.Int64
	CommitFailure atomic.Int64
}

type Consumer struct {
	cfg   Config
	log   *slog.Logger
	store *sink.Store
	cl    *kgo.Client
	Stats Stats

	seen map[int32]bool
}

type PermanentError struct{ Err error }

func (e PermanentError) Error() string { return "permanent: " + e.Err.Error() }
func (e PermanentError) Unwrap() error { return e.Err }

func New(cfg Config, log *slog.Logger, store *sink.Store) (*Consumer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.Pod),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.SessionTimeout(cfg.SessionTimeout),
		kgo.HeartbeatInterval(cfg.SessionTimeout/10),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	return &Consumer{cfg: cfg, log: log, store: store, cl: cl, seen: map[int32]bool{}}, nil
}

func (c *Consumer) Run(ctx context.Context) error {
	defer func() {
		c.cl.AllowRebalance()
		c.cl.Close()
	}()

	stopReport := make(chan struct{})
	defer close(stopReport)
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-stopReport:
				return
			case <-t.C:
				c.report()
			}
		}
	}()

	for {
		fetches := c.cl.PollRecords(ctx, c.cfg.MaxPollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			c.cl.AllowRebalance()
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			c.log.Warn("fetch error", "topic", topic, "partition", p, "err", err)
		})

		done, procErr := c.processBatch(ctx, fetches)
		c.commit(done)
		c.cl.AllowRebalance()

		if procErr != nil {
			if ctx.Err() != nil {
				return nil
			}
			return procErr
		}
	}
}

func (c *Consumer) processBatch(ctx context.Context, fetches kgo.Fetches) (map[int32]*kgo.Record, error) {
	done := map[int32]*kgo.Record{}
	var firstErr error
	fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
		if firstErr != nil || len(ftp.Records) == 0 {
			return
		}
		if !c.seen[ftp.Partition] {
			c.seen[ftp.Partition] = true
			c.log.Info("partition first record", "partition", ftp.Partition, "offset", ftp.Records[0].Offset)
		}
		for _, r := range ftp.Records {
			if err := c.process(ctx, r); err != nil {
				firstErr = fmt.Errorf("partition %d offset %d: %w", r.Partition, r.Offset, err)
				return
			}
			done[r.Partition] = r
		}
	})
	return done, firstErr
}

func (c *Consumer) process(ctx context.Context, r *kgo.Record) error {
	e, err := event.Decode(r.Value)
	if err != nil {
		return PermanentError{err}
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(c.cfg.ProcessingDelay):
	}

	rec := sink.Record{Event: e, Pod: c.cfg.Pod, Topic: r.Topic, Partition: r.Partition, Offset: r.Offset}
	backoff := 100 * time.Millisecond
	for attempt := 1; ; attempt++ {
		writeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		res, err := c.store.Write(writeCtx, rec)
		cancel()
		if err == nil {
			c.Stats.Processed.Add(1)
			switch {
			case res.Inserted:
				c.Stats.Inserted.Add(1)
				if res.OutOfOrder {
					c.Stats.OutOfOrder.Add(1)
				}
			default:
				c.Stats.Duplicates.Add(1)
				c.log.Info("duplicate discarded", "event_id", e.EventID, "user_id", e.UserID, "seq", e.Seq,
					"partition", r.Partition, "offset", r.Offset, "same_content", res.SameContent)
			}
			return nil
		}
		c.Stats.SinkRetries.Add(1)
		c.log.Warn("sink write failed, retrying", "attempt", attempt, "backoff", backoff,
			"partition", r.Partition, "offset", r.Offset, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func (c *Consumer) commit(done map[int32]*kgo.Record) {
	if len(done) == 0 {
		return
	}
	offsets := map[string]map[int32]kgo.EpochOffset{c.cfg.Topic: {}}
	for p, r := range done {
		offsets[c.cfg.Topic][p] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset + 1}
	}

	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.CommitTimeout)
	defer cancel()
	var commitErr error
	c.cl.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			commitErr = err
			return
		}
		for _, t := range resp.Topics {
			for _, p := range t.Partitions {
				if perr := kerr.ErrorForCode(p.ErrorCode); perr != nil {
					commitErr = errors.Join(commitErr, fmt.Errorf("partition %d: %w", p.Partition, perr))
				}
			}
		}
	})
	if commitErr != nil {
		c.Stats.CommitFailure.Add(1)
		c.log.Error("offset commit failed; records will be redelivered", "offsets", fmtOffsets(offsets), "err", commitErr)
		return
	}
	c.Stats.Commits.Add(1)
	c.log.Debug("committed", "offsets", fmtOffsets(offsets))
}

func (c *Consumer) report() {
	c.log.Info("progress",
		"processed", c.Stats.Processed.Load(), "inserted", c.Stats.Inserted.Load(),
		"duplicates", c.Stats.Duplicates.Load(), "out_of_order", c.Stats.OutOfOrder.Load(),
		"sink_retries", c.Stats.SinkRetries.Load(), "commits", c.Stats.Commits.Load(),
		"commit_failures", c.Stats.CommitFailure.Load())
}

func (c *Consumer) Summary() { c.report() }

func fmtOffsets(o map[string]map[int32]kgo.EpochOffset) string {
	var parts []string
	for _, ps := range o {
		for _, p := range slices.Sorted(maps.Keys(ps)) {
			parts = append(parts, fmt.Sprintf("p%d=%d", p, ps[p].Offset))
		}
	}
	return strings.Join(parts, " ")
}
