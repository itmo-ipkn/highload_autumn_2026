package workload

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"

	"github.com/Fadet/highload-hw2/internal/event"
)

// Generator produces the events of one producer in a fixed order:
//
//	round 1: u0001 seq=1, u0002 seq=1, ..., uN seq=1
//	round 2: u0001 seq=2, ...
//
// so every user's seq goes 1, 2, 3, ... without gaps and users are
// interleaved. The sequence state lives only in this value: a restarted
// producer would start again at seq=1 with new event ids, which is why a
// producer must not be restarted within a run.
//
// A Generator is not safe for concurrent use.
type Generator struct {
	spec       Spec
	producerID int
	poisonRate float64
	rng        *rand.Rand
	newID      func() (string, error)

	next  int64 // index of the next event, 0..total-1
	total int64
}

// NewGenerator returns the generator of producer producerID (1-based).
//
// Type, payload and the poison flag come from a PRNG seeded by
// (RunID, producerID), so the same run configuration yields the same
// workload. The poison decision is made here, once per event, and travels
// inside the event: every processing attempt sees the same answer.
// event_id is a random UUIDv4.
func NewGenerator(spec Spec, producerID int, poisonRate float64) (*Generator, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if producerID < 1 || producerID > spec.Producers {
		return nil, fmt.Errorf("PRODUCER_ID: must be in 1..%d, got %d", spec.Producers, producerID)
	}
	if poisonRate < 0 || poisonRate > 1 {
		return nil, fmt.Errorf("POISON_RATE: must be in [0, 1], got %v", poisonRate)
	}
	h := fnv.New64a()
	h.Write([]byte(spec.RunID))
	return &Generator{
		spec:       spec,
		producerID: producerID,
		poisonRate: poisonRate,
		rng:        rand.New(rand.NewPCG(h.Sum64(), uint64(producerID))),
		newID: func() (string, error) {
			id, err := uuid.NewRandom()
			return id.String(), err
		},
		total: int64(spec.UsersPerProducer) * spec.EventsPerUser,
	}, nil
}

// Total is the number of events this producer generates.
func (g *Generator) Total() int64 { return g.total }

// Generated is the number of events returned by Next so far.
func (g *Generator) Generated() int64 { return g.next }

// Next returns the next event, or ok=false when the workload is exhausted.
func (g *Generator) Next(now time.Time) (e event.Event, ok bool, err error) {
	if g.next >= g.total {
		return event.Event{}, false, nil
	}
	users := int64(g.spec.UsersPerProducer)
	k := int(g.next%users) + 1
	seq := g.next/users + 1

	id, err := g.newID()
	if err != nil {
		return event.Event{}, false, fmt.Errorf("generate event_id: %w", err)
	}

	typ := g.pickType()
	p := event.Payload{
		ProducerID: g.producerID,
		Poison:     g.rng.Float64() < g.poisonRate,
		ItemID:     fmt.Sprintf("sku-%d", g.rng.IntN(1000)),
	}
	if typ != event.PageView {
		p.Amount = 1 + g.rng.IntN(5)
	}
	payload, err := json.Marshal(p)
	if err != nil {
		return event.Event{}, false, fmt.Errorf("encode payload: %w", err)
	}

	g.next++
	return event.Event{
		EventID:    id,
		RunID:      g.spec.RunID,
		UserID:     g.spec.UserID(g.producerID, k),
		Type:       typ,
		Seq:        seq,
		ProducedAt: now.UTC(),
		Payload:    payload,
	}, true, nil
}

// pickType: 70% page_view, 20% add_to_cart, 10% purchase.
func (g *Generator) pickType() event.Type {
	switch n := g.rng.IntN(10); {
	case n < 7:
		return event.PageView
	case n < 9:
		return event.AddToCart
	default:
		return event.Purchase
	}
}
