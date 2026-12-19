package events

import (
	"bufio"
	"fmt"
	"io"
	"math/rand"
	"strconv"
	"strings"
	"time"
)

var types = [...]string{"view", "click", "purchase", "refund", "add_to_cart"}

// produced_at uses YYYY-MM-DDTHH:MM:SS with optional dot-separated fractional
// seconds and a required Z or ±HH:MM zone (00–23 hours, 00–59 minutes).
// Dates must exist in the Gregorian calendar; leap seconds are not supported.
func validProducedAt(s string) bool {
	if _, err := time.Parse(time.RFC3339, s); err != nil {
		return false
	}
	// time.Parse also accepts a one-digit hour, a decimal comma, and out-of-range offsets.
	if s[13] != ':' || s[19] == ',' {
		return false
	}
	if strings.HasSuffix(s, "Z") {
		return true
	}
	zone := s[len(s)-6:] // Parse verified the signed, fixed-width offset shape.
	return zone[1:3] <= "23" && zone[4:6] <= "59"
}

// The input contract is one event per line, five unquoted fields and nonnegative amounts.
func parse(line string) (string, int64, bool) {
	f := strings.Split(line, ",")
	if len(f) != 5 {
		return "", 0, false
	}
	for _, s := range f[:2] {
		n, e := strconv.ParseUint(s, 10, 64)
		if e != nil || n == 0 {
			return "", 0, false
		}
	}
	if !validProducedAt(f[3]) {
		return "", 0, false
	}
	known := false
	for _, t := range types {
		if f[2] == t {
			known = true
			break
		}
	}
	whole, frac, ok := strings.Cut(f[4], ".")
	if !known || !ok || whole == "" || len(frac) != 2 {
		return "", 0, false
	}
	n, e := strconv.ParseUint(whole+frac, 10, 63)
	return f[2], int64(n), e == nil
}

const maxRecordBytes = 64 * 1024 // Excludes the line ending.

func Map(r io.Reader, w, diag io.Writer) error {
	s := bufio.NewReaderSize(r, maxRecordBytes+2) // Room for CRLF at the limit.
	b := bufio.NewWriter(w)
	for {
		line, err := s.ReadSlice('\n')
		oversized := err == bufio.ErrBufferFull
		for err == bufio.ErrBufferFull {
			_, err = s.ReadSlice('\n')
		}
		if err != nil && err != io.EOF {
			return err
		}
		if !oversized && err == io.EOF && len(line) == 0 {
			break
		}
		var key string
		var n int64
		var ok bool
		if !oversized {
			record := strings.TrimSuffix(strings.TrimSuffix(string(line), "\n"), "\r")
			if len(record) <= maxRecordBytes {
				key, n, ok = parse(record)
			}
		}
		if !ok {
			if _, e := fmt.Fprintln(diag, "reporter:counter:Events,BadRows,1"); e != nil {
				return e
			}
			continue
		}
		if _, e := fmt.Fprintf(b, "%s\t1\t%d\n", key, n); e != nil {
			return e
		}
	}
	return b.Flush()
}

// Streaming supplies rows sorted by key, including for a combiner invocation.
func Reduce(r io.Reader, w io.Writer) error {
	s := bufio.NewScanner(r)
	key := ""
	var count, sum int64
	flush := func() error {
		if key == "" {
			return nil
		}
		_, err := fmt.Fprintf(w, "%s\t%d\t%d\n", key, count, sum)
		return err
	}
	for s.Scan() {
		f := strings.Split(s.Text(), "\t")
		if len(f) != 3 || f[0] == "" {
			return fmt.Errorf("invalid intermediate row: %q", s.Text())
		}
		c, ec := strconv.ParseInt(f[1], 10, 64)
		n, en := strconv.ParseInt(f[2], 10, 64)
		if ec != nil || en != nil || c <= 0 || n < 0 {
			return fmt.Errorf("invalid pair: %q", s.Text())
		}
		if f[0] != key {
			if err := flush(); err != nil {
				return err
			}
			key = f[0]
			sum = 0
			count = 0
		}
		if sum+n < sum || count+c < count {
			return fmt.Errorf("overflow for %s", key)
		}
		sum += n
		count += c
	}
	if err := s.Err(); err != nil {
		return err
	}
	return flush()
}

func Generate(w, metadata io.Writer, seed, target int64) error {
	rng := rand.New(rand.NewSource(seed))
	b := bufio.NewWriterSize(w, 1<<20)
	var size, rows, bad int64
	for size < target {
		rows++
		var n int
		var err error
		if rows%10000 == 0 {
			bad++
			n, err = fmt.Fprintln(b, "broken")
		} else {
			c := rng.Intn(100000)
			n, err = fmt.Fprintf(b, "%d,%d,%s,2026-01-%02dT%02d:00:00Z,%d.%02d\n", rows, 1+rng.Intn(100000), types[rng.Intn(len(types))], 1+rng.Intn(31), rng.Intn(24), c/100, c%100)
		}
		if err != nil {
			return err
		}
		size += int64(n)
	}
	if err := b.Flush(); err != nil {
		return err
	}
	_, err := fmt.Fprintf(metadata, "rows=%d valid=%d bad=%d\n", rows, rows-bad, bad)
	return err
}
