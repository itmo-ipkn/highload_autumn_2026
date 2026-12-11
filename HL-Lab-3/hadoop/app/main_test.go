package main

import (
	"bytes"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func shuffle(input string) string {
	lines := strings.Split(strings.TrimSpace(input), "\n")
	sort.Strings(lines)
	return strings.Join(lines, "\n") + "\n"
}

func TestMapAndReduce(t *testing.T) {
	input := "1,2,purchase,2026-09-01T00:00:00Z,0.10\n" +
		"2,2,purchase,2026-09-01T00:00:00Z,0.20\n" +
		"3,2,refund,2026-09-01T00:00:00Z,-1.25\n" +
		"broken\n" +
		"4,2,unknown,2026-09-01T00:00:00Z,1.00\n" +
		"5,2,view,bad-date,0.00\n" +
		"6,2,view,2026-09-01T00:00:00Z,NaN\n" +
		"7,0,view,2026-09-01T00:00:00Z,0.00\n" +
		"8,2,purchase,2026-09-01T00:00:00Z,1.001\n"
	var mapped, counters, result, combined bytes.Buffer
	if err := mapEvents(strings.NewReader(input), &mapped, &counters); err != nil {
		t.Fatal(err)
	}
	if counters.String() != "reporter:counter:Events,BadRows,6\n" {
		t.Fatalf("unexpected counter: %q", counters.String())
	}
	if err := reduceEvents(strings.NewReader(shuffle(mapped.String())), &result); err != nil {
		t.Fatal(err)
	}
	if result.String() != "purchase\t2\t30\nrefund\t1\t-125\n" {
		t.Fatalf("incorrect count or money: %q", result.String())
	}
	if err := reduceEvents(strings.NewReader(result.String()), &combined); err != nil {
		t.Fatal(err)
	}
	if combined.String() != result.String() {
		t.Fatal("combiner must accept its own output")
	}
}

func TestGeneratorPipeline(t *testing.T) {
	dir := t.TempDir()
	if err := generate(dir, 1<<20); err != nil {
		t.Fatal(err)
	}
	input, err := os.ReadFile(filepath.Join(dir, "events.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if len(input) < 1<<20 {
		t.Fatal("generated file is too small")
	}
	var mapped, counters, result bytes.Buffer
	if err := mapEvents(bytes.NewReader(input), &mapped, &counters); err != nil {
		t.Fatal(err)
	}
	if counters.String() != "reporter:counter:Events,BadRows,2\n" {
		t.Fatalf("expected two deliberately broken rows, got %q", counters.String())
	}
	if err := reduceEvents(strings.NewReader(shuffle(mapped.String())), &result); err != nil {
		t.Fatal(err)
	}
	expected, err := os.ReadFile(filepath.Join(dir, "expected.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(result.Bytes(), expected) {
		t.Fatal("MapReduce output differs from generator's reference totals")
	}
}

func TestEmptyStreams(t *testing.T) {
	var out, counters bytes.Buffer
	if err := mapEvents(strings.NewReader(""), &out, &counters); err != nil {
		t.Fatal(err)
	}
	if err := reduceEvents(strings.NewReader(""), &out); err != nil {
		t.Fatal(err)
	}
	if out.Len() != 0 {
		t.Fatal("empty input must not produce a record")
	}
}
