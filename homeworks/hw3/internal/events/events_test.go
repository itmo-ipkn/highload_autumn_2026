package events

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"testing"
	"testing/iotest"
)

func TestMap(t *testing.T) {
	valid := "1,2,purchase,2026-03-01T12:15:00Z,1234567.89"
	for _, tc := range []struct{ line, want string }{
		{valid, "purchase\t1\t123456789\n"}, {strings.Replace(valid, "1234567.89", "0.01", 1), "purchase\t1\t1\n"},
		{strings.Replace(valid, "Z", "+03:00", 1), "purchase\t1\t123456789\n"},
		{strings.Replace(valid, "Z", ".123-23:59", 1), "purchase\t1\t123456789\n"},
		{strings.Replace(valid, "Z", "+00:60", 1), ""},
		{strings.Replace(valid, "Z", "+24:00", 1), ""},
		{strings.Replace(valid, "T12:", "T2:", 1), ""},
		{"broken", ""}, {"0" + valid + ",extra", ""}, {strings.Replace(valid, "1,2,", "0,2,", 1), ""}, {strings.Replace(valid, "purchase", "unknown", 1), ""}, {strings.Replace(valid, "03-01", "02-31", 1), ""}, {strings.Replace(valid, ".89", ".891", 1), ""}, {strings.Replace(valid, ".89", ".8x", 1), ""}} {
		var out, diag bytes.Buffer
		if err := Map(strings.NewReader(tc.line), &out, &diag); err != nil {
			t.Fatal(err)
		}
		counter := ""
		if tc.want == "" {
			counter = "reporter:counter:Events,BadRows,1\n"
		}
		if out.String() != tc.want || diag.String() != counter {
			t.Errorf("%q: output %q, stderr %q", tc.line, out.String(), diag.String())
		}
	}
}

func TestMapRecordLimit(t *testing.T) {
	const valid = "1,2,purchase,2026-03-01T12:15:00Z,0.01"
	const row = "purchase\t1\t1\n"
	const bad = "reporter:counter:Events,BadRows,1\n"
	atLimit := strings.Repeat("0", maxRecordBytes-len(valid)) + valid
	long := strings.Repeat("x", 3*maxRecordBytes)
	for _, tc := range []struct{ name, input, output, diag string }{
		{"resume", valid + "\n" + long + "\n" + valid, row + row, bad},
		{"oversized at EOF", long, "", bad},
		{"limit with CRLF", atLimit + "\r\n", row, ""},
		{"one over limit", "0" + atLimit + "\n", "", bad},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, diag bytes.Buffer
			if err := Map(strings.NewReader(tc.input), &out, &diag); err != nil {
				t.Fatal(err)
			}
			if out.String() != tc.output || diag.String() != tc.diag {
				t.Errorf("output %q, stderr %q; want %q, %q", out.String(), diag.String(), tc.output, tc.diag)
			}
		})
	}
}

func TestMapReadErrorWhileSkipping(t *testing.T) {
	want := errors.New("read failed")
	r := io.MultiReader(strings.NewReader(strings.Repeat("x", 2*maxRecordBytes)), iotest.ErrReader(want))
	if err := Map(r, io.Discard, io.Discard); !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func TestCombineStages(t *testing.T) {
	reduce := func(rows string) string {
		t.Helper()
		lines := strings.Split(strings.TrimSpace(rows), "\n")
		sort.Strings(lines)
		var out bytes.Buffer
		if err := Reduce(strings.NewReader(strings.Join(lines, "\n")), &out); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	a := "view\t1\t1\npurchase\t1\t120\n"
	b := "view\t1\t2\npurchase\t1\t345\n"
	c := "purchase\t1\t5\n"
	want := "purchase\t3\t470\nview\t2\t3\n"
	for _, got := range []string{reduce(a + b + c), reduce(reduce(a) + reduce(b) + reduce(c)), reduce(reduce(reduce(a)+reduce(b)) + reduce(c))} {
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}

func TestGenerate(t *testing.T) {
	const size = 600000
	var out, meta, again, meta2 bytes.Buffer
	if err := Generate(&out, &meta, 42, size); err != nil {
		t.Fatal(err)
	}
	if err := Generate(&again, &meta2, 42, size); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), again.Bytes()) || meta.String() != meta2.String() || out.Len() < size {
		t.Fatal("wrong size or non-reproducible dataset")
	}
	rows := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	bad := 0
	for _, line := range rows {
		if _, _, ok := parse(line); !ok {
			bad++
		}
	}
	if bad == 0 || bad != len(rows)/10000 || meta.String() != fmt.Sprintf("rows=%d valid=%d bad=%d\n", len(rows), len(rows)-bad, bad) {
		t.Fatal(meta.String())
	}
}
