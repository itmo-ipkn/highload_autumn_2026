package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	startRPS     = 1.0
	notFoundRate = 0.03
)

var client = &http.Client{Timeout: 5 * time.Second}

type target struct {
	url    string
	lastID atomic.Int64
}

func main() {
	targetRPS, err := strconv.ParseFloat(os.Getenv("TARGET_RPS"), 64)
	if err != nil || targetRPS < startRPS {
		log.Fatalf("invalid TARGET_RPS %q", os.Getenv("TARGET_RPS"))
	}
	rampUp, err := time.ParseDuration(os.Getenv("RAMP_UP"))
	if err != nil || rampUp <= 0 {
		log.Fatalf("invalid RAMP_UP %q", os.Getenv("RAMP_UP"))
	}
	var targets []*target
	for _, url := range strings.Split(os.Getenv("TARGETS"), ",") {
		targets = append(targets, &target{url: url})
	}

	log.Printf("ramping up to %g rps in %s", targetRPS, rampUp)
	start := time.Now()
	next := start
	for i := 0; ; i++ {
		go targets[i%len(targets)].send()

		progress := min(float64(time.Since(start))/float64(rampUp), 1)
		rps := startRPS + (targetRPS-startRPS)*progress
		next = next.Add(time.Duration(float64(time.Second) / rps))
		time.Sleep(time.Until(next))
	}
}

func (t *target) send() {
	lastID := t.lastID.Load()
	p := rand.Float64()
	if lastID == 0 || p < 0.2 {
		t.create()
		return
	}

	id := rand.Int64N(lastID) + 1
	if rand.Float64() < notFoundRate {
		id = lastID + 1_000_000
	}
	url := fmt.Sprintf("%s/items/%d", t.url, id)
	if p < 0.4 {
		t.do(http.MethodPut, url, randomItem())
	} else {
		t.do(http.MethodGet, url, "")
	}
}

func (t *target) create() {
	var created struct {
		ID int64 `json:"id"`
	}
	body := t.do(http.MethodPost, t.url+"/items", randomItem())
	if json.Unmarshal(body, &created) != nil {
		return
	}
	for {
		lastID := t.lastID.Load()
		if created.ID <= lastID || t.lastID.CompareAndSwap(lastID, created.ID) {
			return
		}
	}
}

func (t *target) do(method, url, body string) []byte {
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		log.Print(err)
		return nil
	}
	resp, err := client.Do(req)
	if err != nil {
		log.Print(err)
		return nil
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Print(err)
	}
	return data
}

func randomItem() string {
	return fmt.Sprintf(`{"name":"item-%d","price":%d}`, rand.IntN(1000), rand.IntN(10000))
}
