package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/Fadet/highload-hw2/internal/event"
	"github.com/Fadet/highload-hw2/internal/kafkalog"
	"github.com/Fadet/highload-hw2/internal/sink"
)

type Config struct {
	Pod             string
	Brokers         []string
	Topic           string
	DLTTopic        string
	Group           string
	Attempts        int
	ProcessingDelay time.Duration
	MaxPollRecords  int
	SessionTimeout  time.Duration
	CommitTimeout   time.Duration
	ClientLogLevel  kgo.LogLevel
}

type Stats struct {
	Processed     atomic.Int64
	Inserted      atomic.Int64
	Duplicates    atomic.Int64
	OutOfOrder    atomic.Int64
	SinkRetries   atomic.Int64
	Commits       atomic.Int64
	CommitFailure atomic.Int64
	Aborted       atomic.Int64
	ProcFailures  atomic.Int64
	DLTPublished  atomic.Int64
	DLTRetries    atomic.Int64
}

var errAborted = errors.New("batch aborted for rebalance")

type abortSignal struct {
	mu     sync.Mutex
	ch     chan struct{}
	closed bool
}

func (a *abortSignal) arm() <-chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ch, a.closed = make(chan struct{}), false
	return a.ch
}

func (a *abortSignal) trigger() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ch == nil || a.closed {
		return false
	}
	close(a.ch)
	a.closed = true
	return true
}

type Consumer struct {
	cfg   Config
	log   *slog.Logger
	store *sink.Store
	cl    *kgo.Client
	dlt   *kgo.Client
	adm   *kadm.Client
	Stats Stats

	abort abortSignal

	mu      sync.Mutex
	pending map[int32]kgo.EpochOffset
	fresh   map[int32]bool
}

func New(cfg Config, log *slog.Logger, store *sink.Store) (*Consumer, error) {
	c := &Consumer{cfg: cfg, log: log, store: store, pending: map[int32]kgo.EpochOffset{}, fresh: map[int32]bool{}}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.Pod),
		kgo.WithLogger(kafkalog.New(log, cfg.ClientLogLevel)),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.SessionTimeout(cfg.SessionTimeout),
		kgo.HeartbeatInterval(cfg.SessionTimeout/10),
		kgo.OnPartitionsAssigned(c.onAssigned),
		kgo.OnPartitionsRevoked(c.onRevoked),
		kgo.OnPartitionsLost(c.onLost),
		kgo.OnPartitionsCallbackBlocked(c.onBlocked),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	dlt, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.Pod+"-dlt"),
		kgo.WithLogger(kafkalog.New(log.With("client", "dlt"), cfg.ClientLogLevel)),
		kgo.DefaultProduceTopic(cfg.DLTTopic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowIdempotentProduceCancellation(),
		kgo.ProducerLinger(0),
	)
	if err != nil {
		cl.Close()
		return nil, fmt.Errorf("create dlt client: %w", err)
	}
	c.cl, c.dlt, c.adm = cl, dlt, kadm.NewClient(cl)
	return c, nil
}

func (c *Consumer) Run(ctx context.Context) error {
	defer c.dlt.Close()
	defer c.cl.CloseAllowingRebalance()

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
		abort := c.abort.arm()
		fetches.EachError(func(topic string, p int32, err error) {
			c.log.Warn("fetch error", "topic", topic, "partition", p, "err", err)
		})

		done, rewind, procErr := c.processBatch(ctx, abort, fetches)

		c.mu.Lock()
		for p, r := range done {
			c.pending[p] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset + 1}
		}
		c.mu.Unlock()
		c.commitPending(nil)

		if len(rewind) > 0 && ctx.Err() == nil {
			c.cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{c.cfg.Topic: rewind})
			c.log.Info("rewound fetch position to first unfinished record", "offsets", fmtOffsets(rewind))
		}
		c.cl.AllowRebalance()

		if procErr != nil && !errors.Is(procErr, errAborted) {
			if ctx.Err() != nil {
				return nil
			}
			return procErr
		}
	}
}

func (c *Consumer) processBatch(ctx context.Context, abort <-chan struct{}, fetches kgo.Fetches) (map[int32]*kgo.Record, map[int32]kgo.EpochOffset, error) {
	done := map[int32]*kgo.Record{}
	rewind := map[int32]kgo.EpochOffset{}
	var stopErr error
	fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
		if len(ftp.Records) == 0 {
			return
		}
		c.mu.Lock()
		if c.fresh[ftp.Partition] {
			delete(c.fresh, ftp.Partition)
			c.log.Info("partition first record after assignment", "partition", ftp.Partition, "offset", ftp.Records[0].Offset)
		}
		c.mu.Unlock()
		for _, r := range ftp.Records {
			if stopErr == nil {
				select {
				case <-abort:
					stopErr = errAborted
				case <-ctx.Done():
					stopErr = ctx.Err()
				default:
				}
			}
			if stopErr == nil {
				if err := c.process(ctx, abort, r); err != nil {
					if errors.Is(err, errAborted) || ctx.Err() != nil {
						stopErr = err
					} else {
						stopErr = fmt.Errorf("partition %d offset %d: %w", r.Partition, r.Offset, err)
					}
				}
			}
			if stopErr != nil {
				rewind[r.Partition] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset}
				return
			}
			done[r.Partition] = r
		}
	})
	if errors.Is(stopErr, errAborted) {
		c.Stats.Aborted.Add(1)
		c.log.Info("batch aborted: rebalance is waiting", "completed", fmtRecords(done), "rewind", fmtOffsets(rewind))
	}
	return done, rewind, stopErr
}

func (c *Consumer) process(ctx context.Context, abort <-chan struct{}, r *kgo.Record) error {
	e, decodeErr := event.Decode(r.Value)

	var procErr error
	for attempt := 1; attempt <= c.cfg.Attempts; attempt++ {
		if err := sleep(ctx, abort, c.cfg.ProcessingDelay); err != nil {
			return err
		}
		procErr = handle(e, decodeErr)
		if procErr == nil {
			return c.writeSink(ctx, abort, e, r)
		}
		c.Stats.ProcFailures.Add(1)
		c.log.Warn("processing failed", "attempt", attempt, "of", c.cfg.Attempts,
			"partition", r.Partition, "offset", r.Offset, "event_id", e.EventID, "err", procErr)
	}
	return c.publishDLT(ctx, abort, r, e, procErr)
}

func handle(e event.Event, decodeErr error) error {
	if decodeErr != nil {
		return decodeErr
	}
	poison, err := e.IsPoison()
	if err != nil {
		return err
	}
	if poison {
		return errors.New("poison event: processing always fails")
	}
	return nil
}

func (c *Consumer) writeSink(ctx context.Context, abort <-chan struct{}, e event.Event, r *kgo.Record) error {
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
		if err := sleep(ctx, abort, backoff); err != nil {
			return err
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func (c *Consumer) publishDLT(ctx context.Context, abort <-chan struct{}, r *kgo.Record, e event.Event, cause error) error {
	headers := []kgo.RecordHeader{
		{Key: "dlt.error", Value: []byte(cause.Error())},
		{Key: "dlt.original.topic", Value: []byte(r.Topic)},
		{Key: "dlt.original.partition", Value: []byte(strconv.Itoa(int(r.Partition)))},
		{Key: "dlt.original.offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
		{Key: "dlt.attempts", Value: []byte(strconv.Itoa(c.cfg.Attempts))},
		{Key: "dlt.consumer.pod", Value: []byte(c.cfg.Pod)},
		{Key: "dlt.failed.at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	}
	if e.EventID != "" {
		headers = append(headers, kgo.RecordHeader{Key: "dlt.event_id", Value: []byte(e.EventID)})
	}
	headers = append(headers, r.Headers...)

	backoff := 200 * time.Millisecond
	for attempt := 1; ; attempt++ {
		out := &kgo.Record{Key: r.Key, Value: r.Value, Headers: headers}
		pctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		go func() {
			select {
			case <-abort:
				cancel()
			case <-pctx.Done():
			}
		}()
		res, err := c.dlt.ProduceSync(pctx, out).First()
		cancel()
		if err == nil {
			c.Stats.DLTPublished.Add(1)
			c.log.Info("sent to dlt", "partition", r.Partition, "offset", r.Offset, "event_id", e.EventID,
				"user_id", e.UserID, "seq", e.Seq, "dlt_partition", res.Partition, "dlt_offset", res.Offset,
				"err", cause.Error())
			return nil
		}
		c.Stats.DLTRetries.Add(1)
		c.log.Warn("dlt publish failed or uncertain; source offset not committed, retrying",
			"attempt", attempt, "partition", r.Partition, "offset", r.Offset, "err", err)
		if err := sleep(ctx, abort, backoff); err != nil {
			return err
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func sleep(ctx context.Context, abort <-chan struct{}, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-abort:
		return errAborted
	case <-t.C:
		return nil
	}
}

func (c *Consumer) commitPending(only []int32) {
	c.mu.Lock()
	offsets := map[int32]kgo.EpochOffset{}
	for p, eo := range c.pending {
		if only == nil || slices.Contains(only, p) {
			offsets[p] = eo
		}
	}
	c.mu.Unlock()
	if len(offsets) == 0 {
		return
	}
	if err := c.commitSync(offsets); err != nil {
		c.Stats.CommitFailure.Add(1)
		c.log.Error("offset commit failed; kept as pending", "offsets", fmtOffsets(offsets), "err", err)
		return
	}
	c.Stats.Commits.Add(1)
	c.mu.Lock()
	for p, eo := range offsets {
		if c.pending[p] == eo {
			delete(c.pending, p)
		}
	}
	c.mu.Unlock()
	c.log.Debug("committed", "offsets", fmtOffsets(offsets))
}

func (c *Consumer) commitSync(offsets map[int32]kgo.EpochOffset) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.CommitTimeout)
	defer cancel()
	var commitErr error
	c.cl.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{c.cfg.Topic: offsets},
		func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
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
	return commitErr
}

func (c *Consumer) onBlocked(context.Context, *kgo.Client) {
	if c.abort.trigger() {
		c.log.Info("rebalance waiting for the current batch; aborting it")
	}
}

func (c *Consumer) onAssigned(ctx context.Context, _ *kgo.Client, assigned map[string][]int32) {
	ps := slices.Sorted(slices.Values(assigned[c.cfg.Topic]))
	if len(ps) == 0 {
		return
	}
	c.mu.Lock()
	for _, p := range ps {
		c.fresh[p] = true
	}
	c.mu.Unlock()

	committed := "unknown"
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if resp, err := c.adm.FetchOffsets(fctx, c.cfg.Group); err == nil {
		var parts []string
		for _, p := range ps {
			if o, ok := resp.Lookup(c.cfg.Topic, p); ok && o.Err == nil {
				parts = append(parts, fmt.Sprintf("p%d=%d", p, o.At))
			} else {
				parts = append(parts, fmt.Sprintf("p%d=none", p))
			}
		}
		committed = strings.Join(parts, " ")
	}
	_, gen := c.cl.GroupMetadata()
	c.log.Info("partitions assigned", "partitions", ps, "committed", committed, "generation", gen)
}

func (c *Consumer) onRevoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	ps := slices.Sorted(slices.Values(revoked[c.cfg.Topic]))
	if len(ps) == 0 {
		return
	}
	c.commitPending(ps)
	c.mu.Lock()
	var dropped []string
	for _, p := range ps {
		if eo, ok := c.pending[p]; ok {
			dropped = append(dropped, fmt.Sprintf("p%d=%d", p, eo.Offset))
		}
		delete(c.pending, p)
		delete(c.fresh, p)
	}
	c.mu.Unlock()
	_, gen := c.cl.GroupMetadata()
	if len(dropped) > 0 {
		c.log.Error("partitions revoked with uncommitted progress; new owner will redeliver", "partitions", ps,
			"uncommitted", strings.Join(dropped, " "), "generation", gen)
		return
	}
	c.log.Info("partitions revoked", "partitions", ps, "generation", gen)
}

func (c *Consumer) onLost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	ps := slices.Sorted(slices.Values(lost[c.cfg.Topic]))
	c.mu.Lock()
	var dropped []string
	for _, p := range ps {
		if eo, ok := c.pending[p]; ok {
			dropped = append(dropped, fmt.Sprintf("p%d=%d", p, eo.Offset))
		}
		delete(c.pending, p)
		delete(c.fresh, p)
	}
	c.mu.Unlock()
	c.log.Error("partitions lost; not committing, new owner will redeliver", "partitions", ps,
		"uncommitted", strings.Join(dropped, " "))
}

func (c *Consumer) report() {
	c.mu.Lock()
	pending := fmtOffsets(c.pending)
	c.mu.Unlock()
	c.log.Info("progress",
		"processed", c.Stats.Processed.Load(), "inserted", c.Stats.Inserted.Load(),
		"duplicates", c.Stats.Duplicates.Load(), "out_of_order", c.Stats.OutOfOrder.Load(),
		"sink_retries", c.Stats.SinkRetries.Load(), "commits", c.Stats.Commits.Load(),
		"commit_failures", c.Stats.CommitFailure.Load(), "aborted_batches", c.Stats.Aborted.Load(),
		"processing_failures", c.Stats.ProcFailures.Load(), "dlt_published", c.Stats.DLTPublished.Load(),
		"dlt_retries", c.Stats.DLTRetries.Load(),
		"pending_commit", pending)
}

func (c *Consumer) Summary() { c.report() }

func fmtOffsets(o map[int32]kgo.EpochOffset) string {
	var parts []string
	for _, p := range slices.Sorted(maps.Keys(o)) {
		parts = append(parts, fmt.Sprintf("p%d=%d", p, o[p].Offset))
	}
	return strings.Join(parts, " ")
}

func fmtRecords(m map[int32]*kgo.Record) string {
	var parts []string
	for _, p := range slices.Sorted(maps.Keys(m)) {
		parts = append(parts, fmt.Sprintf("p%d=%d", p, m[p].Offset))
	}
	return strings.Join(parts, " ")
}
