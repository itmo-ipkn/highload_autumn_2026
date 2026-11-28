// Package envcfg reads typed configuration values from environment
// variables. All parse errors name the variable, so misconfigured compose
// services fail at startup with a clear message.
package envcfg

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Getenv looks up a variable; os.Getenv in production, a map in tests.
type Getenv func(string) string

// Reader accumulates errors so a service can report every bad variable at
// once instead of failing on the first one.
type Reader struct {
	get  Getenv
	errs []error
}

// New returns a Reader over get; nil means os.Getenv.
func New(get Getenv) *Reader {
	if get == nil {
		get = os.Getenv
	}
	return &Reader{get: get}
}

// Err returns all accumulated errors.
func (r *Reader) Err() error { return errors.Join(r.errs...) }

func (r *Reader) fail(key string, format string, args ...any) {
	r.errs = append(r.errs, fmt.Errorf("%s: %s", key, fmt.Sprintf(format, args...)))
}

func (r *Reader) raw(key string) string { return strings.TrimSpace(r.get(key)) }

// String returns the value or def when unset.
func (r *Reader) String(key, def string) string {
	if v := r.raw(key); v != "" {
		return v
	}
	return def
}

// Required returns the value and records an error when unset.
func (r *Reader) Required(key string) string {
	v := r.raw(key)
	if v == "" {
		r.fail(key, "is required")
	}
	return v
}

// Int returns the value parsed as int, or def when unset.
func (r *Reader) Int(key string, def int) int {
	v := r.raw(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		r.fail(key, "not an integer: %q", v)
		return def
	}
	return n
}

// Float returns the value parsed as float64, or def when unset.
func (r *Reader) Float(key string, def float64) float64 {
	v := r.raw(key)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		r.fail(key, "not a number: %q", v)
		return def
	}
	return f
}

// Add records err if it is not nil.
func (r *Reader) Add(err error) {
	if err != nil {
		r.errs = append(r.errs, err)
	}
}

// SplitList splits a comma-separated list, trimming blanks and dropping
// empty items.
func SplitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
