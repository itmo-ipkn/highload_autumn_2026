package main

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestFlushWaitsForRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		err := flushPending(t.Context(), time.Second, func(ctx context.Context) error {
			time.Sleep(time.Minute)
			return ctx.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestFlushShutdown(t *testing.T) {
	for _, delay := range []time.Duration{0, time.Minute} {
		t.Run(delay.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				start := time.Now()
				if delay == 0 {
					stop()
				} else {
					time.AfterFunc(delay, stop)
				}
				err := flushPending(ctx, time.Second, func(wait context.Context) error {
					<-wait.Done()
					return wait.Err()
				})
				if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != delay+time.Second {
					t.Fatalf("flush returned %v after %v", err, time.Since(start))
				}
			})
		})
	}
}
