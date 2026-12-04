package main

import (
	"flag"
	"fmt"
	"os"

	"hadoop-mapreduce/internal/generator"
)

const (
	targetMiB   = 200
	brokenEvery = 10000
)

func main() {
	output := flag.String("output", "/tmp/events.csv", "CSV output path")
	flag.Parse()

	if err := generator.Run(*output, targetMiB, brokenEvery); err != nil {
		fmt.Fprintln(os.Stderr, "generate CSV: ", err)
		os.Exit(1)
	}
}
