package event

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func sample() Event {
	return Event{
		EventID:    "0b7f6c1e-5a9d-4f0e-9d5e-2f1c8a7b3e41",
		RunID:      "r1",
		UserID:     "r1-p1-u0001",
		Type:       AddToCart,
		Seq:        7,
		ProducedAt: time.Date(2026, 11, 28, 23, 0, 0, 123456000, time.UTC),
		Payload:    []byte(`{"producer_id":1,"poison":true}`),
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	in := sample()
	b, err := Encode(in)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{`"event_id"`, `"user_id"`, `"type"`, `"seq"`, `"produced_at"`, `"payload"`} {
		if !bytes.Contains(b, []byte(field)) {
			t.Errorf("encoded event lacks %s: %s", field, b)
		}
	}
	out, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if out.EventID != in.EventID || out.UserID != in.UserID || out.Seq != in.Seq ||
		out.Type != in.Type || !out.ProducedAt.Equal(in.ProducedAt) || !bytes.Equal(out.Payload, in.Payload) {
		t.Fatalf("round trip mismatch:\n in=%+v\nout=%+v", in, out)
	}
}

func TestDecodeRejectsInvalid(t *testing.T) {
	cases := map[string]string{
		"not json":      `nope`,
		"empty object":  `{}`,
		"seq zero":      `{"event_id":"x","run_id":"r","user_id":"u","type":"purchase","seq":0,"produced_at":"2026-01-01T00:00:00Z","payload":{}}`,
		"bad type":      `{"event_id":"x","run_id":"r","user_id":"u","type":"click","seq":1,"produced_at":"2026-01-01T00:00:00Z","payload":{}}`,
		"array payload": `{"event_id":"x","run_id":"r","user_id":"u","type":"purchase","seq":1,"produced_at":"2026-01-01T00:00:00Z","payload":[]}`,
	}
	for name, in := range cases {
		if _, err := Decode([]byte(in)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestDecodeReportsAllProblems(t *testing.T) {
	_, err := Decode([]byte(`{}`))
	for _, want := range []string{"event_id", "run_id", "user_id", "type", "seq", "produced_at", "payload"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}

func TestIsPoison(t *testing.T) {
	e := sample()
	if p, err := e.IsPoison(); err != nil || !p {
		t.Fatalf("IsPoison = %v, %v; want true", p, err)
	}
	e.Payload = []byte(`{"producer_id":1}`)
	if p, err := e.IsPoison(); err != nil || p {
		t.Fatalf("IsPoison = %v, %v; want false", p, err)
	}
}

func TestKeyMode(t *testing.T) {
	e := sample()
	if got := KeyUserID.Key(e); string(got) != e.UserID {
		t.Errorf("user_id key = %q", got)
	}
	// none must be a nil key, not an empty one.
	if got := KeyNone.Key(e); got != nil {
		t.Errorf("none key = %#v, want nil", got)
	}
	for _, s := range []string{"user_id", "none"} {
		if _, err := ParseKeyMode(s); err != nil {
			t.Errorf("ParseKeyMode(%q): %v", s, err)
		}
	}
	for _, s := range []string{"", "USER_ID", "random"} {
		if _, err := ParseKeyMode(s); err == nil {
			t.Errorf("ParseKeyMode(%q): expected error", s)
		}
	}
}
