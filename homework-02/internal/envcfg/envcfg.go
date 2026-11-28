package envcfg

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

type Getenv func(string) string

type Reader struct {
	get  Getenv
	errs []error
}

func New(get Getenv) *Reader {
	if get == nil {
		get = os.Getenv
	}
	return &Reader{get: get}
}

func (r *Reader) Err() error { return errors.Join(r.errs...) }

func (r *Reader) fail(key string, format string, args ...any) {
	r.errs = append(r.errs, fmt.Errorf("%s: %s", key, fmt.Sprintf(format, args...)))
}

func (r *Reader) raw(key string) string { return strings.TrimSpace(r.get(key)) }

func (r *Reader) String(key, def string) string {
	if v := r.raw(key); v != "" {
		return v
	}
	return def
}

func (r *Reader) Required(key string) string {
	v := r.raw(key)
	if v == "" {
		r.fail(key, "is required")
	}
	return v
}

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

func (r *Reader) Add(err error) {
	if err != nil {
		r.errs = append(r.errs, err)
	}
}

func SplitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
