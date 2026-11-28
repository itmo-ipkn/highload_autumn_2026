// Command producer generates the bounded workload of one producer pod and
// sends it to the events topic.
//
// Delivery outcome of every generated event is tracked:
//
//	acked      the broker acknowledged the record (acks=all)
//	failed     the client gave up with an error; the event is logged in full
//	uncertain  still buffered or in flight when the process gave up flushing;
//	           it may or may not be in Kafka
//
// On SIGTERM/SIGINT generation stops, buffered records are flushed with a
// separate timeout, and a summary is logged. The exit code is 0 only if
// every generated event was acked.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Fadet/highload-hw2/internal/envcfg"
	"github.com/Fadet/highload-hw2/internal/event"
	"github.com/Fadet/highload-hw2/internal/workload"
)

type config struct {
	spec          workload.Spec
	producerID    int
	brokers       []string
	topic         string
	keyMode       event.KeyMode
	rate          float64 // events per second, this producer only
	poisonRate    float64
	maxBuffered   int
	flushTimeout  time.Duration
	progressEvery time.Duration
}

func loadConfig() (config, error) {
	r := envcfg.New(nil)
	c := config{
		spec:          workload.SpecFromEnv(r),
		producerID:    r.Int("PRODUCER_ID", 0),
		brokers:       envcfg.SplitList(r.String("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092")),
		topic:         r.String("EVENTS_TOPIC", "events"),
		rate:          r.Float("RATE_PER_PRODUCER", 20),
		poisonRate:    r.Float("POISON_RATE", 0.02),
		maxBuffered:   r.Int("MAX_BUFFERED_RECORDS", 1000),
		flushTimeout:  time.Duration(r.Int("FLUSH_TIMEOUT_MS", 20000)) * time.Millisecond,
		progressEvery: 5 * time.Second,
	}
	km, err := event.ParseKeyMode(r.String("KEY_MODE", string(event.KeyUserID)))
	r.Add(err)
	c.keyMode = km
	r.Add(check(c.rate > 0, "RATE_PER_PRODUCER: must be > 0, got %v", c.rate))
	r.Add(check(c.maxBuffered >= 1, "MAX_BUFFERED_RECORDS: must be >= 1, got %d", c.maxBuffered))
	r.Add(check(c.flushTimeout > 0, "FLUSH_TIMEOUT_MS: must be > 0"))
	r.Add(check(len(c.brokers) > 0, "KAFKA_BROKERS: must not be empty"))
	return c, r.Err()
}

func check(ok bool, format string, args ...any) error {
	if ok {
		return nil
	}
	return fmt.Errorf(format, args...)
}

// stats is updated from produce promises (called serially by the client)
// and read by the main goroutine.
type stats struct {
	generated atomic.Int64
	acked     atomic.Int64
	pending   sync.WaitGroup // one per produced record, Done in its promise
	failed    atomic.Int64
	uncertain atomic.Int64

	mu          sync.Mutex
	perPart     map[int32]int64 // acked records per partition
	ackedNoKey  int64           // acked records whose key was nil
	firstFailed error
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	cfg, err := loadConfig()
	if err != nil {
		log.Error("invalid configuration", "err", err)
		os.Exit(2)
	}
	log = log.With("producer_id", cfg.producerID, "run_id", cfg.spec.RunID)
	os.Exit(run(log, cfg))
}

func run(log *slog.Logger, cfg config) int {
	gen, err := workload.NewGenerator(cfg.spec, cfg.producerID, cfg.poisonRate)
	if err != nil {
		log.Error("invalid workload", "err", err)
		return 2
	}

	// Explicit producer settings. Most equal franz-go v1.22.3 defaults; they
	// are spelled out so the configuration does not depend on them.
	//   acks=all                  -> RequiredAcks(AllISRAcks())
	//   enable.idempotence=true   -> default; we never call DisableIdempotentWrite
	//   retries=unbounded         -> RecordRetries default (MaxInt64)
	//   delivery.timeout.ms=inf   -> no RecordDeliveryTimeout
	//   linger.ms=10              -> ProducerLinger(10ms)
	//   partitioner               -> UniformBytesPartitioner(64KiB, adaptive, keys):
	//                                keyed records: murmur2(key) % partitions;
	//                                nil key: sticky partition, switched after 64KiB
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.brokers...),
		kgo.ClientID(fmt.Sprintf("producer-%d", cfg.producerID)),
		kgo.DefaultProduceTopic(cfg.topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(10*time.Millisecond),
		kgo.MaxBufferedRecords(cfg.maxBuffered),
		kgo.RecordPartitioner(kgo.UniformBytesPartitioner(64<<10, true, true, nil)),
	)
	if err != nil {
		log.Error("create kafka client", "err", err)
		return 2
	}

	log.Info("producer starting",
		"brokers", cfg.brokers, "topic", cfg.topic, "key_mode", cfg.keyMode,
		"rate_per_producer", cfg.rate, "users", cfg.spec.UsersPerProducer,
		"events_per_user", cfg.spec.EventsPerUser, "total", gen.Total(),
		"poison_rate", cfg.poisonRate, "max_buffered", cfg.maxBuffered,
		"flush_timeout", cfg.flushTimeout)

	// genCtx stops generation on SIGTERM/SIGINT or on the first failed
	// delivery. It is NOT passed to Produce: franz-go uses the record context
	// to cancel buffered records, and those must still be flushed.
	genCtx, stopGen := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stopGen()
	failCtx, failGen := context.WithCancelCause(genCtx)
	defer failGen(nil)

	st := &stats{perPart: map[int32]int64{}}
	var closing atomic.Bool // set once we stop waiting for deliveries
	promise := func(r *kgo.Record, err error) {
		// Called serially by the client; must not block.
		defer st.pending.Done()
		if err == nil {
			st.acked.Add(1)
			st.mu.Lock()
			st.perPart[r.Partition]++
			if r.Key == nil {
				st.ackedNoKey++
			}
			st.mu.Unlock()
			return
		}
		if closing.Load() {
			st.uncertain.Add(1)
			log.Warn("delivery uncertain at shutdown", "err", err, "event", string(r.Value))
			return
		}
		st.failed.Add(1)
		st.mu.Lock()
		if st.firstFailed == nil {
			st.firstFailed = err
		}
		st.mu.Unlock()
		log.Error("delivery failed", "err", err, "event", string(r.Value))
		failGen(fmt.Errorf("delivery failed: %w", err))
	}

	genErr := generate(failCtx, log, cfg, gen, cl, st, promise)
	reason := "workload complete"
	switch {
	case genErr != nil:
		reason = "generation error: " + genErr.Error()
	case context.Cause(failCtx) != nil && genCtx.Err() == nil:
		reason = context.Cause(failCtx).Error()
	case genCtx.Err() != nil:
		reason = "signal received"
	}
	log.Info("generation stopped", "reason", reason,
		"generated", st.generated.Load(), "buffered", cl.BufferedProduceRecords())

	// Flush with its own context: generation is cancelled, flushing is not.
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), cfg.flushTimeout)
	flushStart := time.Now()
	flushErr := cl.Flush(flushCtx)
	cancelFlush()
	if flushErr != nil {
		log.Error("flush incomplete", "err", flushErr, "after", time.Since(flushStart).Round(time.Millisecond),
			"still_buffered", cl.BufferedProduceRecords())
	} else {
		log.Info("flush complete", "took", time.Since(flushStart).Round(time.Millisecond))
	}
	// Records still buffered now are failed by Close with ErrClientClosed;
	// the promise classifies them as uncertain.
	closing.Store(true)
	cl.Close()
	// Close fails the remaining records, but their promises run
	// asynchronously; wait for every promise before summarising.
	if !waitTimeout(&st.pending, 5*time.Second) {
		log.Error("not all delivery promises returned after close",
			"unaccounted", st.generated.Load()-st.acked.Load()-st.failed.Load()-st.uncertain.Load())
	}

	st.mu.Lock()
	perPart := fmt.Sprint(st.perPart)
	noKey := st.ackedNoKey
	st.mu.Unlock()
	generated, acked := st.generated.Load(), st.acked.Load()
	failed, uncertain := st.failed.Load(), st.uncertain.Load()
	complete := genErr == nil && generated == gen.Total() && acked == generated
	log.Info("producer summary",
		"complete", complete, "total", gen.Total(), "generated", generated,
		"acked", acked, "failed", failed, "uncertain", uncertain,
		"acked_per_partition", perPart, "acked_nil_key", noKey)

	if acked != generated || genErr != nil {
		return 1
	}
	return 0
}

func waitTimeout(wg *sync.WaitGroup, d time.Duration) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}

// generate emits events at cfg.rate until the workload is exhausted or ctx
// is cancelled.
func generate(ctx context.Context, log *slog.Logger, cfg config, gen *workload.Generator,
	cl *kgo.Client, st *stats, promise func(*kgo.Record, error)) error {
	interval := time.Duration(float64(time.Second) / cfg.rate)
	tick := time.NewTicker(interval)
	defer tick.Stop()
	progress := time.NewTicker(cfg.progressEvery)
	defer progress.Stop()

	lastReport, lastGenerated := time.Now(), int64(0)
	report := func() {
		now := time.Now()
		g := st.generated.Load()
		log.Info("progress", "generated", g, "total", gen.Total(), "acked", st.acked.Load(),
			"failed", st.failed.Load(), "buffered", cl.BufferedProduceRecords(),
			"rate", fmt.Sprintf("%.1f/s", float64(g-lastGenerated)/now.Sub(lastReport).Seconds()))
		lastReport, lastGenerated = now, g
	}

	for gen.Generated() < gen.Total() {
		select {
		case <-ctx.Done():
			return nil
		case <-progress.C:
			report()
			continue
		case <-tick.C:
		}

		// Backpressure without a blocking Produce: wait until the client has
		// room. Only this goroutine adds records, so after the wait Produce
		// will not block. While brokers are unavailable this pauses
		// generation instead of piling up records.
		for cl.BufferedProduceRecords() >= int64(cfg.maxBuffered) {
			select {
			case <-ctx.Done():
				return nil
			case <-progress.C:
				report()
			case <-time.After(20 * time.Millisecond):
			}
		}

		e, ok, err := gen.Next(time.Now())
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		value, err := event.Encode(e)
		if err != nil {
			return err
		}
		st.generated.Add(1)
		st.pending.Add(1)
		// The record is built once; client retries resend these exact bytes,
		// so event_id and seq never change for a logical event.
		cl.Produce(context.Background(), &kgo.Record{
			Key:       cfg.keyMode.Key(e),
			Value:     value,
			Timestamp: e.ProducedAt,
		}, promise)
	}
	report()
	if gen.Generated() < gen.Total() {
		return errors.New("generator stopped early")
	}
	return nil
}
