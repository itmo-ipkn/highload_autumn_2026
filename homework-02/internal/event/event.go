// Package event defines the message produced to the events topic and the
// rules for choosing its Kafka key.
package event

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Type is the business type of an event.
type Type string

const (
	PageView  Type = "page_view"
	AddToCart Type = "add_to_cart"
	Purchase  Type = "purchase"
)

// Types lists every valid Type.
var Types = []Type{PageView, AddToCart, Purchase}

// Event is the JSON value of a record in the events topic.
//
// EventID and Seq are assigned once, at generation time. Retries of the same
// logical event must reuse the same Event value (and therefore the same
// encoded bytes).
type Event struct {
	EventID    string          `json:"event_id"`
	RunID      string          `json:"run_id"`
	UserID     string          `json:"user_id"`
	Type       Type            `json:"type"`
	Seq        int64           `json:"seq"`
	ProducedAt time.Time       `json:"produced_at"`
	Payload    json.RawMessage `json:"payload"`
}

// Payload is the payload our producers generate. The model allows any JSON
// object; consumers only rely on the "poison" field.
type Payload struct {
	ProducerID int    `json:"producer_id"`
	Poison     bool   `json:"poison"`
	ItemID     string `json:"item_id,omitempty"`
	Amount     int    `json:"amount,omitempty"`
}

// Encode returns the JSON encoding of e.
func Encode(e Event) ([]byte, error) {
	return json.Marshal(e)
}

// Decode parses and validates a record value. A record that cannot be
// decoded will never become valid on retry, so callers treat the error as a
// permanent processing failure.
func Decode(b []byte) (Event, error) {
	var e Event
	dec := json.NewDecoder(bytes.NewReader(b))
	if err := dec.Decode(&e); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}
	if err := e.Validate(); err != nil {
		return Event{}, err
	}
	return e, nil
}

// Validate checks the required fields.
func (e Event) Validate() error {
	var errs []error
	if e.EventID == "" {
		errs = append(errs, errors.New("event_id is empty"))
	}
	if e.RunID == "" {
		errs = append(errs, errors.New("run_id is empty"))
	}
	if e.UserID == "" {
		errs = append(errs, errors.New("user_id is empty"))
	}
	switch e.Type {
	case PageView, AddToCart, Purchase:
	default:
		errs = append(errs, fmt.Errorf("unknown type %q", e.Type))
	}
	if e.Seq < 1 {
		errs = append(errs, fmt.Errorf("seq %d < 1", e.Seq))
	}
	if e.ProducedAt.IsZero() {
		errs = append(errs, errors.New("produced_at is empty"))
	}
	if len(e.Payload) == 0 || e.Payload[0] != '{' {
		errs = append(errs, errors.New("payload is not a JSON object"))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("invalid event: %w", err)
	}
	return nil
}

// IsPoison reports whether the producer marked the event as poison.
func (e Event) IsPoison() (bool, error) {
	var p struct {
		Poison bool `json:"poison"`
	}
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		return false, fmt.Errorf("decode payload: %w", err)
	}
	return p.Poison, nil
}

// KeyMode selects the Kafka record key.
type KeyMode string

const (
	// KeyUserID keys every record by user_id, so all events of a user land
	// in the same partition.
	KeyUserID KeyMode = "user_id"
	// KeyNone sends records without a key (nil, not an empty slice); the
	// client's partitioner picks the partition.
	KeyNone KeyMode = "none"
)

// ParseKeyMode parses KEY_MODE.
func ParseKeyMode(s string) (KeyMode, error) {
	switch m := KeyMode(s); m {
	case KeyUserID, KeyNone:
		return m, nil
	default:
		return "", fmt.Errorf("KEY_MODE must be %q or %q, got %q", KeyUserID, KeyNone, s)
	}
}

// Key returns the record key for e. In KeyNone mode it returns nil, so
// Kafka stores a null key. A null key and an empty key are different things:
// the partitioner's behaviour for each is checked against the client source
// when the producer is wired up.
func (m KeyMode) Key(e Event) []byte {
	if m == KeyUserID {
		return []byte(e.UserID)
	}
	return nil
}
