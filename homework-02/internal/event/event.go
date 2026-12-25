package event

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type Type string

const (
	PageView  Type = "page_view"
	AddToCart Type = "add_to_cart"
	Purchase  Type = "purchase"
)

var Types = []Type{PageView, AddToCart, Purchase}

type Event struct {
	EventID    string          `json:"event_id"`
	RunID      string          `json:"run_id"`
	UserID     string          `json:"user_id"`
	Type       Type            `json:"type"`
	Seq        int64           `json:"seq"`
	ProducedAt time.Time       `json:"produced_at"`
	Payload    json.RawMessage `json:"payload"`
}

type Payload struct {
	ProducerID int    `json:"producer_id"`
	Poison     bool   `json:"poison"`
	ItemID     string `json:"item_id,omitempty"`
	Amount     int    `json:"amount,omitempty"`
}

func Encode(e Event) ([]byte, error) {
	return json.Marshal(e)
}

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

func (e Event) IsPoison() (bool, error) {
	var p struct {
		Poison bool `json:"poison"`
	}
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		return false, fmt.Errorf("decode payload: %w", err)
	}
	return p.Poison, nil
}

type KeyMode string

const (
	KeyUserID KeyMode = "user_id"
	KeyNone   KeyMode = "none"
)

func ParseKeyMode(s string) (KeyMode, error) {
	switch m := KeyMode(s); m {
	case KeyUserID, KeyNone:
		return m, nil
	default:
		return "", fmt.Errorf("KEY_MODE must be %q or %q, got %q", KeyUserID, KeyNone, s)
	}
}

func (m KeyMode) Key(e Event) []byte {
	if m == KeyUserID {
		return []byte(e.UserID)
	}
	return nil
}
