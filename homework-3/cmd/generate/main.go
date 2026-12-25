package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"time"
)

var types = []struct {
	name   string
	weight int
	paid   bool
}{
	{"view", 60, false},
	{"click", 25, false},
	{"add_to_cart", 9, true},
	{"purchase", 5, true},
	{"refund", 1, true},
}

func main() {
	count := flag.Int("count", 3_000_000, "number of lines")
	malformedRate := flag.Float64("malformed", 0.001, "share of malformed lines")
	flag.Parse()

	rnd := rand.New(rand.NewPCG(1, 2))
	start := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	out := bufio.NewWriterSize(os.Stdout, 1<<20)

	for i := range *count {
		if rnd.Float64() < *malformedRate {
			fmt.Fprintf(out, "malformed line %d\n", i)
			continue
		}
		eventType, amount := randomType(rnd)
		producedAt := start.Add(time.Duration(rnd.IntN(91*24*3600)) * time.Second)
		fmt.Fprintf(out, "%016x%016x,%d,%s,%s,%.2f\n",
			rnd.Uint64(), rnd.Uint64(), rnd.IntN(100_000)+1, eventType, producedAt.Format(time.RFC3339), amount)
	}
	if err := out.Flush(); err != nil {
		log.Fatal(err)
	}
}

func randomType(rnd *rand.Rand) (string, float64) {
	n := rnd.IntN(100)
	for _, t := range types {
		if n >= t.weight {
			n -= t.weight
			continue
		}
		if !t.paid {
			return t.name, 0
		}
		return t.name, math.Exp(3 + rnd.NormFloat64())
	}
	return types[0].name, 0
}
