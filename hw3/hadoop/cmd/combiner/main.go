package main

import (
	"fmt"
	"os"

	"hadoop-mapreduce/internal/aggregator"
)

func main() {
	if err := aggregator.Run(os.Stdin, os.Stdout, false); err != nil {
		fmt.Fprintln(os.Stderr, "combiner: ", err)
		os.Exit(1)
	}
}
