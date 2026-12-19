package main

import (
	"strings"
	"testing"
)

func TestTargetBytes(t *testing.T) {
	t.Setenv("EVENT_SEED", "42")
	for _, tc := range []struct {
		input string
		want  int64
	}{
		{"", 234881024}, {"0234881024", 234881024}, {"010", 10},
		{"9223372036854775807", 9223372036854775807},
		{"9223372036854775808", -1}, {"0x10", -1}, {"+10", -1}, {"-1", -1},
	} {
		t.Run(tc.input, func(t *testing.T) {
			t.Setenv("EVENT_TARGET_BYTES", tc.input)
			c, err := loadConfig()
			if tc.want < 0 {
				if err == nil || !strings.Contains(err.Error(), "EVENT_TARGET_BYTES") {
					t.Fatalf("expected target error, got %v", err)
				}
			} else if err != nil || c.Target != tc.want {
				t.Fatalf("target = %d, err = %v; want %d", c.Target, err, tc.want)
			}
		})
	}
}
