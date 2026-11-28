package verify

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/Fadet/highload-hw2/internal/workload"
)

type SinkRow struct {
	EventID    string
	UserID     string
	Seq        int64
	UserOrd    int64
	OutOfOrder bool
}

type DLTRecord struct {
	Partition int32
	Offset    int64
	EventID   string
	UserID    string
	Seq       int64
	HeadersOK bool
}

type Duplicates struct {
	Attempts         int64
	DistinctEvents   int64
	DifferentContent int64
}

type key struct {
	user string
	seq  int64
}

type UserGap struct {
	User    string
	Missing []int64
}

type UserOrder struct {
	User       string
	Violations int64
}

type Report struct {
	Expected int64

	SinkEvents      int64
	DLTRecords      int64
	DLTDistinct     int64
	DLTExtraCopies  int64
	DLTBadHeaders   int64
	Accounted       int64
	Missing         int64
	UsersNoEvents   []string
	Gaps            []UserGap
	Conflicts       []string
	InSinkAndDLT    int64
	Unexpected      []string
	Duplicates      Duplicates
	OrderViolations int64
	OrderStored     int64
	OrderByUser     []UserOrder
	OrdAnomalies    []string
}

func (r Report) Complete() bool {
	return r.Missing == 0 && len(r.Conflicts) == 0 && r.InSinkAndDLT == 0 &&
		len(r.Unexpected) == 0 && r.Duplicates.DifferentContent == 0 && len(r.OrdAnomalies) == 0
}

func Analyze(spec workload.Spec, sink []SinkRow, dlt []DLTRecord, dups Duplicates) Report {
	r := Report{Expected: spec.TotalEvents(), SinkEvents: int64(len(sink)), DLTRecords: int64(len(dlt)), Duplicates: dups}

	expectedUsers := map[string]bool{}
	for _, u := range spec.AllUsers() {
		expectedUsers[u] = true
	}
	inRange := func(k key) bool { return expectedUsers[k.user] && k.seq >= 1 && k.seq <= spec.EventsPerUser }

	ids := map[key]string{}
	note := func(k key, id, src string) bool {
		if prev, ok := ids[k]; ok && prev != id {
			r.Conflicts = append(r.Conflicts, fmt.Sprintf("%s seq=%d: event_id %s and %s (%s)", k.user, k.seq, prev, id, src))
			return false
		}
		ids[k] = id
		return true
	}

	inSink := map[key]bool{}
	for _, row := range sink {
		k := key{row.UserID, row.Seq}
		note(k, row.EventID, "sink")
		inSink[k] = true
		if !inRange(k) {
			r.Unexpected = append(r.Unexpected, fmt.Sprintf("sink %s seq=%d", k.user, k.seq))
		}
	}

	inDLT := map[key]bool{}
	seenDLT := map[string]bool{}
	for _, d := range dlt {
		if !d.HeadersOK {
			r.DLTBadHeaders++
		}
		if seenDLT[d.EventID] {
			r.DLTExtraCopies++
			continue
		}
		seenDLT[d.EventID] = true
		k := key{d.UserID, d.Seq}
		consistent := note(k, d.EventID, "dlt")
		inDLT[k] = true
		if !inRange(k) {
			r.Unexpected = append(r.Unexpected, fmt.Sprintf("dlt %s seq=%d", k.user, k.seq))
		}
		if consistent && inSink[k] {
			r.InSinkAndDLT++
		}
	}
	r.DLTDistinct = int64(len(seenDLT))

	for _, u := range spec.AllUsers() {
		var missing []int64
		for s := int64(1); s <= spec.EventsPerUser; s++ {
			k := key{u, s}
			if inSink[k] || inDLT[k] {
				r.Accounted++
			} else {
				missing = append(missing, s)
			}
		}
		r.Missing += int64(len(missing))
		switch {
		case int64(len(missing)) == spec.EventsPerUser:
			r.UsersNoEvents = append(r.UsersNoEvents, u)
		case len(missing) > 0:
			r.Gaps = append(r.Gaps, UserGap{User: u, Missing: missing})
		}
	}

	byUser := map[string][]SinkRow{}
	for _, row := range sink {
		byUser[row.UserID] = append(byUser[row.UserID], row)
		if row.OutOfOrder {
			r.OrderStored++
		}
	}
	for _, u := range slices.Sorted(maps.Keys(byUser)) {
		rows := byUser[u]
		slices.SortFunc(rows, func(a, b SinkRow) int { return cmp.Compare(a.UserOrd, b.UserOrd) })
		var maxSeq, violations int64
		for i, row := range rows {
			if row.UserOrd != int64(i+1) {
				r.OrdAnomalies = append(r.OrdAnomalies, fmt.Sprintf("%s: user_ord %d at position %d", u, row.UserOrd, i+1))
				break
			}
			if row.Seq < maxSeq {
				violations++
			}
			maxSeq = max(maxSeq, row.Seq)
		}
		if violations > 0 {
			r.OrderByUser = append(r.OrderByUser, UserOrder{User: u, Violations: violations})
			r.OrderViolations += violations
		}
	}
	slices.SortStableFunc(r.OrderByUser, func(a, b UserOrder) int { return cmp.Compare(b.Violations, a.Violations) })
	return r
}

func Ranges(seqs []int64) string {
	var parts []string
	for i := 0; i < len(seqs); {
		j := i
		for j+1 < len(seqs) && seqs[j+1] == seqs[j]+1 {
			j++
		}
		if i == j {
			parts = append(parts, fmt.Sprint(seqs[i]))
		} else {
			parts = append(parts, fmt.Sprintf("%d-%d", seqs[i], seqs[j]))
		}
		i = j + 1
	}
	return strings.Join(parts, ",")
}
