package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Fadet/highload-hw2/internal/event"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("SINK_TEST_DSN")
	if dsn == "" {
		t.Skip("SINK_TEST_DSN not set")
	}
	ctx := context.Background()
	schema := fmt.Sprintf("t_%d_%d", time.Now().UnixNano(), rand.IntN(1e6))

	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c, err := pgx.Connect(context.Background(), dsn)
		if err == nil {
			c.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
			c.Close(context.Background())
		}
	})

	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()

	st, err := Open(ctx, u.String(), 32)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)

	ddl, err := os.ReadFile("../../deploy/postgres/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Pool().Exec(ctx, string(ddl)); err != nil {
		t.Fatal(err)
	}
	return st
}

func ev(user string, seq int64) event.Event {
	return event.Event{
		EventID:    uuid.NewString(),
		RunID:      "rtest",
		UserID:     user,
		Type:       event.PageView,
		Seq:        seq,
		ProducedAt: time.Now().UTC(),
		Payload:    json.RawMessage(`{"producer_id":1,"poison":false}`),
	}
}

func rec(e event.Event, pod string, off int64) Record {
	return Record{Event: e, Pod: pod, Topic: "events", Partition: 0, Offset: off}
}

func count(t *testing.T, st *Store, q string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := st.Pool().QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDuplicateKeepsOriginalAndIsCounted(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	e := ev("u1", 1)

	r1, err := st.Write(ctx, rec(e, "consumer-1", 10))
	if err != nil {
		t.Fatal(err)
	}
	if !r1.Inserted || r1.UserOrd != 1 || r1.OutOfOrder {
		t.Fatalf("first write: %+v", r1)
	}
	r2, err := st.Write(ctx, rec(e, "consumer-2", 99))
	if err != nil {
		t.Fatal(err)
	}
	if r2.Inserted || !r2.SameContent {
		t.Fatalf("second write: %+v", r2)
	}

	var pod string
	var off int64
	if err := st.Pool().QueryRow(ctx, "SELECT consumer_pod, kafka_offset FROM events_sink WHERE event_id = $1", e.EventID).Scan(&pod, &off); err != nil {
		t.Fatal(err)
	}
	if pod != "consumer-1" || off != 10 {
		t.Fatalf("original row overwritten: pod=%s offset=%d", pod, off)
	}
	if n := count(t, st, "SELECT count(*) FROM duplicate_attempts WHERE event_id = $1 AND consumer_pod = 'consumer-2' AND kafka_offset = 99", e.EventID); n != 1 {
		t.Fatalf("duplicate attempts = %d", n)
	}
	if n := count(t, st, "SELECT last_ord FROM user_progress WHERE user_id = 'u1'"); n != 1 {
		t.Fatalf("duplicate advanced user_progress: last_ord=%d", n)
	}
}

func TestDuplicateWithDifferentContentIsFlagged(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	e := ev("u1", 1)
	if _, err := st.Write(ctx, rec(e, "c1", 1)); err != nil {
		t.Fatal(err)
	}
	other := e
	other.Seq = 2
	r, err := st.Write(ctx, rec(other, "c1", 2))
	if err != nil {
		t.Fatal(err)
	}
	if r.Inserted || r.SameContent {
		t.Fatalf("conflicting event_id: %+v", r)
	}
}

func TestConcurrentSameEventInsertsOnce(t *testing.T) {
	st := testStore(t)
	e := ev("u1", 1)
	const n = 24
	var wg sync.WaitGroup
	results := make([]Result, n)
	errs := make([]error, n)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i], errs[i] = st.Write(context.Background(), rec(e, fmt.Sprintf("c%d", i), int64(i)))
		}()
	}
	close(start)
	wg.Wait()

	inserted := 0
	for i := range n {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		if results[i].Inserted {
			inserted++
		}
	}
	if inserted != 1 {
		t.Fatalf("inserted %d times", inserted)
	}
	if got := count(t, st, "SELECT count(*) FROM events_sink"); got != 1 {
		t.Fatalf("rows = %d", got)
	}
	if got := count(t, st, "SELECT count(*) FROM duplicate_attempts"); got != n-1 {
		t.Fatalf("duplicate attempts = %d, want %d", got, n-1)
	}
}

func TestOutOfOrderMetric(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	e1, e2, e3 := ev("u1", 1), ev("u1", 2), ev("u1", 3)
	want := []struct {
		e   event.Event
		ins bool
		ord int64
		ooo bool
	}{
		{e1, true, 1, false},
		{e3, true, 2, false},
		{e3, false, 0, false},
		{e2, true, 3, true},
		{e1, false, 0, false},
	}
	for i, w := range want {
		r, err := st.Write(ctx, rec(w.e, "c1", int64(i)))
		if err != nil {
			t.Fatal(err)
		}
		if r.Inserted != w.ins || r.UserOrd != w.ord || r.OutOfOrder != w.ooo {
			t.Fatalf("step %d (seq %d): got %+v, want inserted=%v ord=%d ooo=%v", i, w.e.Seq, r, w.ins, w.ord, w.ooo)
		}
	}
	if n := count(t, st, "SELECT count(*) FROM events_sink WHERE out_of_order"); n != 1 {
		t.Fatalf("out_of_order rows = %d", n)
	}
	if n := count(t, st, "SELECT max_seq FROM user_progress WHERE user_id = 'u1'"); n != 3 {
		t.Fatalf("max_seq = %d", n)
	}
}

func TestConcurrentWritesOfOneUserGetContiguousOrd(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	const n = 60
	evs := make([]event.Event, n)
	for i := range evs {
		evs[i] = ev("u1", int64(i+1))
	}
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for _, e := range evs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := st.Write(ctx, rec(e, "c", e.Seq)); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	rows, err := st.Pool().Query(ctx, "SELECT user_ord, seq, max_seq_before, out_of_order FROM events_sink WHERE user_id = 'u1' ORDER BY user_ord")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var expectOrd, maxSeq, flagged, recomputed int64 = 1, 0, 0, 0
	for rows.Next() {
		var ord, seq, before int64
		var ooo bool
		if err := rows.Scan(&ord, &seq, &before, &ooo); err != nil {
			t.Fatal(err)
		}
		if ord != expectOrd {
			t.Fatalf("user_ord %d, want %d", ord, expectOrd)
		}
		if before != maxSeq {
			t.Fatalf("ord %d: max_seq_before=%d, recomputed %d", ord, before, maxSeq)
		}
		if seq < maxSeq {
			recomputed++
		}
		if ooo {
			flagged++
		}
		maxSeq = max(maxSeq, seq)
		expectOrd++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if expectOrd-1 != n {
		t.Fatalf("rows = %d", expectOrd-1)
	}
	if flagged != recomputed {
		t.Fatalf("flagged %d, recomputed %d", flagged, recomputed)
	}
	t.Logf("%d concurrent inserts, %d out of order", n, flagged)
}

func TestUserOrdFollowsCommitOrder(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	if _, err := st.Write(ctx, rec(ev("u1", 1), "c", 1)); err != nil {
		t.Fatal(err)
	}

	tx, err := st.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT 1 FROM user_progress WHERE user_id = 'u1' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}

	done := make(chan Result, 1)
	go func() {
		r, err := st.Write(ctx, rec(ev("u1", 2), "c", 2))
		if err != nil {
			t.Error(err)
		}
		done <- r
	}()
	select {
	case r := <-done:
		t.Fatalf("write did not wait for the user lock: %+v", r)
	case <-time.After(300 * time.Millisecond):
	}

	if _, err := tx.Exec(ctx, "UPDATE user_progress SET last_ord = last_ord + 1, max_seq = GREATEST(max_seq, 5) WHERE user_id = 'u1'"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO events_sink (event_id, run_id, user_id, seq, type, produced_at, payload,
		consumer_pod, topic, kafka_partition, kafka_offset, user_ord, max_seq_before)
		VALUES ($1, 'rtest', 'u1', 5, 'page_view', now(), '{}', 'blocker', 'events', 0, 5, 2, 1)`, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	r := <-done
	if !r.Inserted || r.UserOrd != 3 || !r.OutOfOrder {
		t.Fatalf("waiting write: %+v, want ord=3 out_of_order=true", r)
	}
}
