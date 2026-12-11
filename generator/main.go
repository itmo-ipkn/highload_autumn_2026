package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"time"
)

func main() {
	sizeMiB := flag.Int64("size-mib", 200, "Minimum CSV size in MiB")
	flag.Parse()

	if *sizeMiB < 1 {
		log.Fatal("size-mib must be positive")
	}

	eventTypes := []string{"view", "click", "add_to_cart", "purchase", "refund"}
	random := rand.New(rand.NewSource(42))
	start := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	writer := bufio.NewWriterSize(os.Stdout, 64*1024)
	remaining := *sizeMiB * 1024 * 1024

	for eventID := int64(1); remaining > 0; eventID++ {
		userID := random.Intn(100_000) + 1
		eventType := eventTypes[random.Intn(len(eventTypes))]
		producedAt := start.Add(time.Duration(eventID-1) * time.Second)
		amountCents := 0

		if eventType == "purchase" || eventType == "refund" {
			amountCents = random.Intn(50_000) + 1
		}

		written, err := fmt.Fprintf(writer, "%d,%d,%s,%s,%d.%02d\n",
			eventID, userID, eventType, producedAt.Format(time.RFC3339),
			amountCents/100, amountCents%100,
		)
		if err != nil {
			log.Fatal(err)
		}
		remaining -= int64(written)
	}

	if err := writer.Flush(); err != nil {
		log.Fatal(err)
	}
}
