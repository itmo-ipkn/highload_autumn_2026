package workload

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/Fadet/highload-hw2/internal/envcfg"
	"github.com/Fadet/highload-hw2/internal/event"
)

func env(m map[string]string) *envcfg.Reader {
	return envcfg.New(func(k string) string { return m[k] })
}

func TestSpecFromEnv(t *testing.T) {
	r := env(map[string]string{"RUN_ID": "r20261128-2300", "PRODUCERS": "3", "USERS_PER_PRODUCER": "2", "EVENTS_PER_USER": "5"})
	s := SpecFromEnv(r)
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	if s.TotalEvents() != 30 {
		t.Fatalf("TotalEvents = %d", s.TotalEvents())
	}
}

func TestSpecFromEnvErrors(t *testing.T) {
	r := env(map[string]string{"RUN_ID": "Bad_ID", "PRODUCERS": "0", "USERS_PER_PRODUCER": "abc", "EVENTS_PER_USER": "-1"})
	SpecFromEnv(r)
	err := r.Err()
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, key := range []string{"RUN_ID", "PRODUCERS", "USERS_PER_PRODUCER", "EVENTS_PER_USER"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error does not mention %s: %v", key, err)
		}
	}

	r = env(map[string]string{})
	SpecFromEnv(r)
	if r.Err() == nil || !strings.Contains(r.Err().Error(), "RUN_ID") {
		t.Fatalf("missing RUN_ID not reported: %v", r.Err())
	}
}

func TestOwnershipIsDisjoint(t *testing.T) {
	s := Spec{RunID: "r1", Producers: 3, UsersPerProducer: 50, EventsPerUser: 1}
	owner := map[string]int{}
	for p := 1; p <= s.Producers; p++ {
		for _, u := range s.Users(p) {
			if prev, ok := owner[u]; ok {
				t.Fatalf("user %s owned by producers %d and %d", u, prev, p)
			}
			owner[u] = p
		}
	}
	if len(owner) != 150 || len(s.AllUsers()) != 150 {
		t.Fatalf("got %d users", len(owner))
	}
	if got := s.UserID(2, 7); got != "r1-p2-u0007" {
		t.Fatalf("UserID = %q", got)
	}
}

func TestGeneratorSequencesAreGapless(t *testing.T) {
	s := Spec{RunID: "r1", Producers: 3, UsersPerProducer: 4, EventsPerUser: 25}
	g, err := NewGenerator(s, 2, 0.02)
	if err != nil {
		t.Fatal(err)
	}
	last := map[string]int64{}
	ids := map[string]bool{}
	now := time.Now()
	for {
		e, ok, err := g.Next(now)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if !strings.HasPrefix(e.UserID, "r1-p2-") {
			t.Fatalf("producer 2 generated foreign user %s", e.UserID)
		}
		if e.Seq != last[e.UserID]+1 {
			t.Fatalf("user %s: seq %d after %d", e.UserID, e.Seq, last[e.UserID])
		}
		last[e.UserID] = e.Seq
		if ids[e.EventID] {
			t.Fatalf("duplicate event_id %s", e.EventID)
		}
		ids[e.EventID] = true
		b, err := event.Encode(e)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := event.Decode(b); err != nil {
			t.Fatalf("generated event does not validate: %v", err)
		}
	}
	if g.Generated() != g.Total() || g.Total() != 100 {
		t.Fatalf("generated %d of %d", g.Generated(), g.Total())
	}
	for _, u := range s.Users(2) {
		if last[u] != s.EventsPerUser {
			t.Fatalf("user %s ended at seq %d", u, last[u])
		}
	}
	if _, ok, _ := g.Next(now); ok {
		t.Fatal("Next after exhaustion returned an event")
	}
}

func poisonFlags(t *testing.T, s Spec, producer int, rate float64) []bool {
	t.Helper()
	g, err := NewGenerator(s, producer, rate)
	if err != nil {
		t.Fatal(err)
	}
	var flags []bool
	for {
		e, ok, err := g.Next(time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return flags
		}
		p, err := e.IsPoison()
		if err != nil {
			t.Fatal(err)
		}
		flags = append(flags, p)
	}
}

func TestPoisonRateAndDeterminism(t *testing.T) {
	s := Spec{RunID: "r1", Producers: 3, UsersPerProducer: 100, EventsPerUser: 1000}
	a := poisonFlags(t, s, 1, 0.02)
	n := 0
	for _, p := range a {
		if p {
			n++
		}
	}
	// 100k Bernoulli(0.02) trials: sd ~ 0.00044, allow ~4.5 sd.
	if rate := float64(n) / float64(len(a)); math.Abs(rate-0.02) > 0.002 {
		t.Fatalf("poison rate %.4f", rate)
	}

	b := poisonFlags(t, s, 1, 0.02)
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("same run and producer gave different poison flag at event %d", i)
		}
	}
	c := poisonFlags(t, s, 2, 0.02)
	same := true
	for i := range a {
		if a[i] != c[i] {
			same = false
			break
		}
	}
	if same {
		t.Fatal("producers 1 and 2 produced identical poison streams")
	}
}

func TestNewGeneratorValidates(t *testing.T) {
	s := Spec{RunID: "r1", Producers: 3, UsersPerProducer: 1, EventsPerUser: 1}
	for _, tc := range []struct {
		p    int
		rate float64
	}{{0, 0.02}, {4, 0.02}, {1, -0.1}, {1, 1.5}} {
		if _, err := NewGenerator(s, tc.p, tc.rate); err == nil {
			t.Errorf("NewGenerator(p=%d, rate=%v): expected error", tc.p, tc.rate)
		}
	}
}
