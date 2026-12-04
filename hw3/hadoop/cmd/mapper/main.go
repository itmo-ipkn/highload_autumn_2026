package main

import (
	"fmt"
	"os"

	"hadoop-mapreduce/internal/mapper"
)

func main() {
	if err := mapper.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "mapper:", err)
		os.Exit(1)
	}
}
