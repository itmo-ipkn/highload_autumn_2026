package consumer

import (
	"errors"
	"testing"
	"time"

	"github.com/Fadet/highload-hw2/internal/event"
)

func TestHandle(t *testing.T) {
	ok := event.Event{EventID: "x", Payload: []byte(`{"poison":false}`), ProducedAt: time.Now()}
	if err := handle(ok, nil); err != nil {
		t.Fatalf("valid event: %v", err)
	}
	poison := ok
	poison.Payload = []byte(`{"poison":true}`)
	for i := 0; i < 3; i++ {
		if err := handle(poison, nil); err == nil {
			t.Fatal("poison event handled successfully")
		}
	}
	decodeErr := errors.New("bad json")
	if err := handle(event.Event{}, decodeErr); !errors.Is(err, decodeErr) {
		t.Fatalf("decode error not propagated: %v", err)
	}
}
