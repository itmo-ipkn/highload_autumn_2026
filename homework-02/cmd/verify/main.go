package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Fadet/highload-hw2/internal/envcfg"
	"github.com/Fadet/highload-hw2/internal/event"
	"github.com/Fadet/highload-hw2/internal/verify"
	"github.com/Fadet/highload-hw2/internal/workload"
)

const (
	exitOK          = 0
	exitIncomplete  = 1
	exitInfra       = 2
	exitProvisional = 3
)

type config struct {
	spec     workload.Spec
	brokers  []string
	topic    string
	dltTopic string
	group    string
	dsn      string
	timeout  time.Duration
	limit    int
}

func main() {
	r := envcfg.New(nil)
	login := r.String("GITHUB_LOGIN", "")
	fmt.Printf("%s %s\n", orUnknown(login), time.Now().Format("2006-01-02 15:04:05 MST -07:00"))

	spec := workload.Spec{
		RunID:            r.String("RUN_ID", ""),
		Producers:        r.Int("PRODUCERS", 3),
		UsersPerProducer: r.Int("USERS_PER_PRODUCER", 10),
		EventsPerUser:    int64(r.Int("EVENTS_PER_USER", 300)),
	}
	cfg := config{timeout: 60 * time.Second}
	flag.StringVar(&spec.RunID, "run", spec.RunID, "run id (env RUN_ID)")
	flag.IntVar(&spec.Producers, "producers", spec.Producers, "producers (env PRODUCERS)")
	flag.IntVar(&spec.UsersPerProducer, "users", spec.UsersPerProducer, "users per producer (env USERS_PER_PRODUCER)")
	flag.Int64Var(&spec.EventsPerUser, "events", spec.EventsPerUser, "events per user (env EVENTS_PER_USER)")
	brokers := flag.String("brokers", r.String("KAFKA_BROKERS", "localhost:19092,localhost:19093,localhost:19094"), "seed brokers (env KAFKA_BROKERS)")
	flag.StringVar(&cfg.topic, "topic", r.String("EVENTS_TOPIC", "events"), "events topic")
	flag.StringVar(&cfg.dltTopic, "dlt-topic", r.String("DLT_TOPIC", "events.dlt"), "dead letter topic")
	flag.StringVar(&cfg.group, "group", r.String("CONSUMER_GROUP", "events-processor"), "consumer group whose lag defines the boundary")
	flag.StringVar(&cfg.dsn, "dsn", r.String("SINK_DSN", "postgres://sink:sink@localhost:15432/sink?sslmode=disable"), "sink DSN (env SINK_DSN)")
	flag.IntVar(&cfg.limit, "limit", 10, "max users listed per section")
	flag.Parse()
	cfg.spec, cfg.brokers = spec, envcfg.SplitList(*brokers)

	if err := errors.Join(r.Err(), spec.Validate()); err != nil {
		fmt.Println("error: invalid configuration:", err)
		os.Exit(exitInfra)
	}
	if login == "" {
		fmt.Println("warning: GITHUB_LOGIN is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.timeout)
	defer cancel()
	code, err := run(ctx, cfg)
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(exitInfra)
	}
	os.Exit(code)
}

type boundary struct {
	at         time.Time
	groupState string
	lag        map[int32]int64
	lagTotal   int64
	lagKnown   bool
	eventsEnd  map[int32]int64
	dltStart   map[int32]int64
	dltEnd     map[int32]int64
}

func run(ctx context.Context, cfg config) (int, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.brokers...))
	if err != nil {
		return 0, fmt.Errorf("kafka client: %w", err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)

	before, err := takeBoundary(ctx, adm, cfg)
	if err != nil {
		return 0, err
	}
	dlt, undecodable, err := readDLT(ctx, cfg, before)
	if err != nil {
		return 0, err
	}
	sinkRows, dups, err := readSink(ctx, cfg)
	if err != nil {
		return 0, err
	}
	after, err := takeBoundary(ctx, adm, cfg)
	if err != nil {
		return 0, err
	}

	rep := verify.Analyze(cfg.spec, sinkRows, dlt, dups)

	var provisional []string
	if !before.lagKnown || !after.lagKnown {
		provisional = append(provisional, "consumer group lag unknown")
	} else if before.lagTotal > 0 || after.lagTotal > 0 {
		provisional = append(provisional, fmt.Sprintf("consumer lag %d > 0", after.lagTotal))
	}
	if !maps.Equal(before.eventsEnd, after.eventsEnd) {
		provisional = append(provisional, "events topic grew during verification (producers active)")
	}

	printReport(cfg, before, after, rep, undecodable, provisional)

	switch {
	case rep.Complete():
		return exitOK, nil
	case len(provisional) > 0:
		return exitProvisional, nil
	default:
		return exitIncomplete, nil
	}
}

func takeBoundary(ctx context.Context, adm *kadm.Client, cfg config) (boundary, error) {
	b := boundary{at: time.Now(), lag: map[int32]int64{}, eventsEnd: map[int32]int64{}, dltStart: map[int32]int64{}, dltEnd: map[int32]int64{}}

	lags, err := adm.Lag(ctx, cfg.group)
	if err != nil {
		return b, fmt.Errorf("group lag: %w", err)
	}
	if gl, ok := lags[cfg.group]; ok && gl.Error() == nil {
		b.groupState = gl.State
		b.lagKnown = true
		for _, ml := range gl.Lag.Sorted() {
			if ml.Topic != cfg.topic {
				continue
			}
			if ml.Lag < 0 {
				b.lagKnown = false
				continue
			}
			b.lag[ml.Partition] = ml.Lag
			b.lagTotal += ml.Lag
		}
		if len(b.lag) == 0 {
			b.lagKnown = false
		}
	} else if ok {
		b.groupState = fmt.Sprintf("error: %v", gl.Error())
	}

	if err := listed(ctx, adm.ListEndOffsets, cfg.topic, b.eventsEnd); err != nil {
		return b, err
	}
	if err := listed(ctx, adm.ListStartOffsets, cfg.dltTopic, b.dltStart); err != nil {
		return b, err
	}
	if err := listed(ctx, adm.ListEndOffsets, cfg.dltTopic, b.dltEnd); err != nil {
		return b, err
	}
	return b, nil
}

func listed(ctx context.Context, fn func(context.Context, ...string) (kadm.ListedOffsets, error), topic string, into map[int32]int64) error {
	offs, err := fn(ctx, topic)
	if err != nil {
		return fmt.Errorf("list offsets %s: %w", topic, err)
	}
	var errs []error
	offs.Each(func(o kadm.ListedOffset) {
		if o.Err != nil {
			errs = append(errs, fmt.Errorf("%s/%d: %w", o.Topic, o.Partition, o.Err))
			return
		}
		into[o.Partition] = o.Offset
	})
	if len(into) == 0 && len(errs) == 0 {
		errs = append(errs, fmt.Errorf("topic %s has no partitions", topic))
	}
	return errors.Join(errs...)
}

var requiredHeaders = []string{"dlt.error", "dlt.original.topic", "dlt.original.partition", "dlt.original.offset"}

func readDLT(ctx context.Context, cfg config, b boundary) ([]verify.DLTRecord, int, error) {
	parts := map[int32]kgo.Offset{}
	remaining := map[int32]int64{}
	for p, end := range b.dltEnd {
		if start := b.dltStart[p]; end > start {
			parts[p] = kgo.NewOffset().At(start)
			remaining[p] = end
		}
	}
	if len(parts) == 0 {
		return nil, 0, nil
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{cfg.dltTopic: parts}),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("dlt reader: %w", err)
	}
	defer cl.Close()

	var out []verify.DLTRecord
	undecodable := 0
	for len(remaining) > 0 {
		fetches := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return nil, 0, fmt.Errorf("reading %s to boundary %v: %w", cfg.dltTopic, b.dltEnd, err)
		}
		var ferr error
		fetches.EachError(func(t string, p int32, err error) { ferr = errors.Join(ferr, fmt.Errorf("%s/%d: %w", t, p, err)) })
		if ferr != nil {
			return nil, 0, fmt.Errorf("fetch dlt: %w", ferr)
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			end, ok := remaining[rec.Partition]
			if !ok || rec.Offset >= end {
				return
			}
			if rec.Offset+1 >= end {
				delete(remaining, rec.Partition)
			}
			e, err := event.Decode(rec.Value)
			if err != nil {
				undecodable++
				return
			}
			if e.RunID != cfg.spec.RunID {
				return
			}
			headers := map[string]bool{}
			for _, h := range rec.Headers {
				headers[h.Key] = len(h.Value) > 0
			}
			ok = true
			for _, h := range requiredHeaders {
				ok = ok && headers[h]
			}
			out = append(out, verify.DLTRecord{Partition: rec.Partition, Offset: rec.Offset,
				EventID: e.EventID, UserID: e.UserID, Seq: e.Seq, HeadersOK: ok})
		})
	}
	return out, undecodable, nil
}

func readSink(ctx context.Context, cfg config) ([]verify.SinkRow, verify.Duplicates, error) {
	conn, err := pgx.Connect(ctx, cfg.dsn)
	if err != nil {
		return nil, verify.Duplicates{}, fmt.Errorf("connect sink: %w", err)
	}
	defer conn.Close(context.Background())

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, verify.Duplicates{}, fmt.Errorf("begin sink snapshot: %w", err)
	}
	defer tx.Rollback(context.Background())

	rows, err := tx.Query(ctx, `SELECT event_id::text, user_id, seq, user_ord, out_of_order FROM events_sink WHERE run_id = $1`, cfg.spec.RunID)
	if err != nil {
		return nil, verify.Duplicates{}, fmt.Errorf("query sink: %w", err)
	}
	var out []verify.SinkRow
	for rows.Next() {
		var r verify.SinkRow
		if err := rows.Scan(&r.EventID, &r.UserID, &r.Seq, &r.UserOrd, &r.OutOfOrder); err != nil {
			return nil, verify.Duplicates{}, fmt.Errorf("scan sink: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, verify.Duplicates{}, fmt.Errorf("read sink: %w", err)
	}

	var d verify.Duplicates
	err = tx.QueryRow(ctx, `SELECT count(*), count(DISTINCT event_id), count(*) FILTER (WHERE NOT same_content)
		FROM duplicate_attempts WHERE run_id = $1`, cfg.spec.RunID).Scan(&d.Attempts, &d.DistinctEvents, &d.DifferentContent)
	if err != nil {
		return nil, verify.Duplicates{}, fmt.Errorf("query duplicates: %w", err)
	}
	return out, d, nil
}

func printReport(cfg config, before, after boundary, rep verify.Report, undecodable int, provisional []string) {
	s := cfg.spec
	fmt.Printf("run: %s  expected: %d producers x %d users x %d events = %d\n",
		s.RunID, s.Producers, s.UsersPerProducer, s.EventsPerUser, rep.Expected)
	fmt.Println("boundary:")
	fmt.Printf("  group %s: state=%s lag=%s (before) / %s (after)\n", cfg.group, orUnknown(after.groupState), fmtLag(before), fmtLag(after))
	fmt.Printf("  %s end offsets: %s\n", cfg.topic, fmtOffsets(after.eventsEnd))
	fmt.Printf("  %s read without consumer group up to high watermarks %s\n", cfg.dltTopic, fmtOffsets(before.dltEnd))
	fmt.Printf("  sink read in one REPEATABLE READ snapshot after the DLT read\n")
	if len(provisional) > 0 {
		fmt.Printf("status: PROVISIONAL (%s)\n", strings.Join(provisional, "; "))
	} else {
		fmt.Println("status: FINAL (lag 0, events topic unchanged during verification)")
	}

	fmt.Println("completeness (sink + events.dlt, DLT deduplicated by event_id):")
	fmt.Printf("  sink events: %d\n", rep.SinkEvents)
	fmt.Printf("  dlt events: %d distinct (%d records, %d extra copies, %d without required headers)\n",
		rep.DLTDistinct, rep.DLTRecords, rep.DLTExtraCopies, rep.DLTBadHeaders)
	if undecodable > 0 {
		fmt.Printf("  dlt records that could not be decoded (any run): %d\n", undecodable)
	}
	fmt.Printf("  accounted: %d/%d  missing: %d\n", rep.Accounted, rep.Expected, rep.Missing)
	fmt.Printf("  users without any event: %d%s\n", len(rep.UsersNoEvents), listUsers(rep.UsersNoEvents, cfg.limit))
	fmt.Printf("  users with gaps: %d\n", len(rep.Gaps))
	for i, g := range rep.Gaps {
		if i == cfg.limit {
			fmt.Printf("    ... %d more\n", len(rep.Gaps)-cfg.limit)
			break
		}
		fmt.Printf("    %s missing seq %s\n", g.User, verify.Ranges(g.Missing))
	}
	fmt.Printf("  seq conflicts (same user+seq, different event_id): %d\n", len(rep.Conflicts))
	printList(rep.Conflicts, cfg.limit)
	fmt.Printf("  events both in sink and dlt: %d\n", rep.InSinkAndDLT)
	fmt.Printf("  unexpected events (outside the run's users/seq range): %d\n", len(rep.Unexpected))
	printList(rep.Unexpected, cfg.limit)

	fmt.Println("duplicates discarded by the sink:")
	fmt.Printf("  attempts: %d (distinct event_ids: %d, different content: %d)\n",
		rep.Duplicates.Attempts, rep.Duplicates.DistinctEvents, rep.Duplicates.DifferentContent)

	fmt.Println("ordering (sink insert order per user; duplicates and dlt excluded):")
	fmt.Printf("  violations: %d in %d users (stored out_of_order flags: %d)\n",
		rep.OrderViolations, len(rep.OrderByUser), rep.OrderStored)
	for i, u := range rep.OrderByUser {
		if i == cfg.limit {
			fmt.Printf("    ... %d more\n", len(rep.OrderByUser)-cfg.limit)
			break
		}
		fmt.Printf("    %s: %d\n", u.User, u.Violations)
	}
	if len(rep.OrdAnomalies) > 0 {
		fmt.Printf("  user_ord anomalies: %d\n", len(rep.OrdAnomalies))
		printList(rep.OrdAnomalies, cfg.limit)
	}

	switch {
	case rep.Complete():
		fmt.Println("result: OK")
	case len(provisional) > 0:
		fmt.Println("result: INCOMPLETE (provisional: processing may still be catching up)")
	default:
		fmt.Println("result: FAILED")
	}
}

func fmtLag(b boundary) string {
	if !b.lagKnown {
		return "unknown"
	}
	return fmt.Sprintf("%d [%s]", b.lagTotal, fmtOffsets(b.lag))
}

func fmtOffsets(m map[int32]int64) string {
	ps := make([]int32, 0, len(m))
	for p := range m {
		ps = append(ps, p)
	}
	slices.Sort(ps)
	parts := make([]string, len(ps))
	for i, p := range ps {
		parts[i] = fmt.Sprintf("p%d=%d", p, m[p])
	}
	return strings.Join(parts, " ")
}

func listUsers(users []string, limit int) string {
	if len(users) == 0 {
		return ""
	}
	if len(users) > limit {
		return fmt.Sprintf(" (%s, ... %d more)", strings.Join(users[:limit], ", "), len(users)-limit)
	}
	return " (" + strings.Join(users, ", ") + ")"
}

func printList(items []string, limit int) {
	for i, it := range items {
		if i == limit {
			fmt.Printf("    ... %d more\n", len(items)-limit)
			return
		}
		fmt.Println("    " + it)
	}
}

func orUnknown(s string) string {
	if s == "" {
		return "unknown"
	}
	return s
}
