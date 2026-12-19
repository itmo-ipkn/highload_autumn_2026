package main

import (
	"fmt"
	"os"

	"highload/hw3/internal/events"
)

func run() error {
	if len(os.Args) == 2 {
		switch os.Args[1] {
		case "map":
			return events.Map(os.Stdin, os.Stdout, os.Stderr)
		case "reduce":
			return events.Reduce(os.Stdin, os.Stdout)
		case "generate":
			c, err := loadConfig()
			if err != nil {
				return err
			}
			if c.Target <= 0 {
				return fmt.Errorf("EVENT_TARGET_BYTES must be positive")
			}
			return events.Generate(os.Stdout, os.Stderr, c.Seed, c.Target)
		}
	}
	return fmt.Errorf("usage: events generate|map|reduce")
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
