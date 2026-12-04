package main

import (
	"fmt"
	"os"

	"hadoop-mapreduce/internal/aggregator"
)

func main() {
	if err := aggregator.Run(os.Stdin, os.Stdout, true); err != nil {
		fmt.Fprintln(os.Stderr, "reducer:", err)
		os.Exit(1)
	}
}
