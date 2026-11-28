package verify

import (
	"fmt"
	"testing"

	"github.com/Fadet/highload-hw2/internal/workload"
)

var spec = workload.Spec{RunID: "r1", Producers: 2, UsersPerProducer: 2, EventsPerUser: 5}

func full() []SinkRow {
	var rows []SinkRow
	for _, u := range spec.AllUsers() {
		for s := int64(1); s <= spec.EventsPerUser; s++ {
			rows = append(rows, SinkRow{EventID: fmt.Sprintf("%s-%d", u, s), UserID: u, Seq: s, UserOrd: s})
		}
	}
	return rows
}

func without(rows []SinkRow, drop func(SinkRow) bool) []SinkRow {
	var out []SinkRow
	for _, r := range rows {
		if !drop(r) {
			out = append(out, r)
		}
	}
	return out
}

func renumber(rows []SinkRow) []SinkRow {
	ord := map[string]int64{}
	for i := range rows {
		ord[rows[i].UserID]++
		rows[i].UserOrd = ord[rows[i].UserID]
	}
	return rows
}

func TestComplete(t *testing.T) {
	r := Analyze(spec, full(), nil, Duplicates{})
	if !r.Complete() || r.Accounted != 20 || r.Missing != 0 || r.OrderViolations != 0 {
		t.Fatalf("%+v", r)
	}
}

func TestMissingTailAndAbsentUser(t *testing.T) {
	u1, u4 := spec.UserID(1, 1), spec.UserID(2, 2)
	rows := renumber(without(full(), func(r SinkRow) bool {
		return (r.UserID == u1 && r.Seq >= 4) || r.UserID == u4
	}))
	r := Analyze(spec, rows, nil, Duplicates{})
	if r.Complete() || r.Missing != 7 {
		t.Fatalf("missing=%d complete=%v", r.Missing, r.Complete())
	}
	if len(r.UsersNoEvents) != 1 || r.UsersNoEvents[0] != u4 {
		t.Fatalf("users without events: %v", r.UsersNoEvents)
	}
	if len(r.Gaps) != 1 || r.Gaps[0].User != u1 || Ranges(r.Gaps[0].Missing) != "4-5" {
		t.Fatalf("gaps: %+v", r.Gaps)
	}
}

func TestDLTAccountsForGapAndIsDeduplicated(t *testing.T) {
	u := spec.UserID(1, 2)
	rows := renumber(without(full(), func(r SinkRow) bool { return r.UserID == u && r.Seq == 3 }))
	id := fmt.Sprintf("%s-%d", u, 3)
	dlt := []DLTRecord{
		{EventID: id, UserID: u, Seq: 3, HeadersOK: true},
		{EventID: id, UserID: u, Seq: 3, HeadersOK: true},
	}
	r := Analyze(spec, rows, dlt, Duplicates{})
	if !r.Complete() || r.Accounted != 20 || r.DLTDistinct != 1 || r.DLTExtraCopies != 1 {
		t.Fatalf("%+v", r)
	}
}

func TestConflictsAndOverlap(t *testing.T) {
	u := spec.UserID(2, 1)
	rows := full()
	dlt := []DLTRecord{
		{EventID: "other-id", UserID: u, Seq: 2, HeadersOK: true},
		{EventID: fmt.Sprintf("%s-%d", u, 4), UserID: u, Seq: 4, HeadersOK: false},
		{EventID: "x", UserID: "r1-p9-u0001", Seq: 1, HeadersOK: true},
	}
	r := Analyze(spec, rows, dlt, Duplicates{})
	if r.Complete() {
		t.Fatal("expected failure")
	}
	if len(r.Conflicts) != 1 || r.InSinkAndDLT != 1 || len(r.Unexpected) != 1 || r.DLTBadHeaders != 1 {
		t.Fatalf("conflicts=%v overlap=%d unexpected=%v badHeaders=%d", r.Conflicts, r.InSinkAndDLT, r.Unexpected, r.DLTBadHeaders)
	}
}

func TestOrderingUsesInsertOrderNotSeq(t *testing.T) {
	u := spec.UserID(1, 1)
	rows := full()
	for i := range rows {
		if rows[i].UserID == u {
			rows[i].UserOrd = map[int64]int64{1: 1, 2: 3, 3: 2, 4: 5, 5: 4}[rows[i].Seq]
		}
	}
	r := Analyze(spec, rows, nil, Duplicates{})
	if r.OrderViolations != 2 || len(r.OrderByUser) != 1 || r.OrderByUser[0].User != u {
		t.Fatalf("violations=%d byUser=%v", r.OrderViolations, r.OrderByUser)
	}
	if !r.Complete() {
		t.Fatal("ordering violations must not affect completeness")
	}
}

func TestUserOrdGapIsAnomaly(t *testing.T) {
	rows := full()
	rows[0].UserOrd = 9
	if r := Analyze(spec, rows, nil, Duplicates{}); len(r.OrdAnomalies) == 0 || r.Complete() {
		t.Fatalf("anomalies=%v", r.OrdAnomalies)
	}
}

func TestDifferentContentDuplicateFails(t *testing.T) {
	if r := Analyze(spec, full(), nil, Duplicates{Attempts: 3, DistinctEvents: 2, DifferentContent: 1}); r.Complete() {
		t.Fatal("different-content duplicate must fail")
	}
	if r := Analyze(spec, full(), nil, Duplicates{Attempts: 3, DistinctEvents: 2}); !r.Complete() {
		t.Fatal("plain duplicates must not fail")
	}
}

func TestRanges(t *testing.T) {
	if got := Ranges([]int64{1, 2, 3, 5, 7, 8}); got != "1-3,5,7-8" {
		t.Fatal(got)
	}
}
