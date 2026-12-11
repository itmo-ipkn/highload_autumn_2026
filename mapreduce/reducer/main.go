package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
)

func writeTotal(output *bufio.Writer, eventType string, count, amount int64) {
	if _, err := fmt.Fprintf(output, "%s\t%d\t%d\n", eventType, count, amount); err != nil {
		log.Fatal(err)
	}
}

func main() {
	input := bufio.NewScanner(os.Stdin)
	output := bufio.NewWriter(os.Stdout)

	var currentType string
	var totalCount, totalAmount int64

	for input.Scan() {
		fields := strings.Split(input.Text(), "\t")
		if len(fields) != 3 || fields[0] == "" {
			log.Fatalf("invalid aggregate: %q", input.Text())
		}

		eventType := fields[0]
		count, countErr := strconv.ParseInt(fields[1], 10, 64)
		amount, amountErr := strconv.ParseInt(fields[2], 10, 64)
		if countErr != nil || amountErr != nil || count < 1 {
			log.Fatalf("invalid aggregate: %q", input.Text())
		}

		if eventType != currentType {
			if currentType != "" {
				writeTotal(output, currentType, totalCount, totalAmount)
			}
			currentType = eventType
			totalCount, totalAmount = 0, 0
		}

		totalCount += count
		totalAmount += amount
	}

	if err := input.Err(); err != nil {
		log.Fatal(err)
	}
	if currentType != "" {
		writeTotal(output, currentType, totalCount, totalAmount)
	}
	if err := output.Flush(); err != nil {
		log.Fatal(err)
	}
}
