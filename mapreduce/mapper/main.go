package main

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

func parseEvent(line string) (string, int64, bool) {
	reader := csv.NewReader(strings.NewReader(line))
	reader.FieldsPerRecord = 5

	fields, err := reader.Read()
	if err != nil {
		return "", 0, false
	}

	eventID, eventErr := strconv.ParseUint(fields[0], 10, 64)
	userID, userErr := strconv.ParseUint(fields[1], 10, 64)
	eventType := fields[2]
	_, timeErr := time.Parse(time.RFC3339, fields[3])

	whole, fraction, hasDecimal := strings.Cut(fields[4], ".")
	if !hasDecimal {
		fraction = "00"
	}
	if len(fraction) == 1 {
		fraction += "0"
	}
	if whole == "" || whole == "-" || whole == "+" || len(fraction) != 2 {
		return "", 0, false
	}
	amount, amountErr := strconv.ParseInt(whole+fraction, 10, 64)

	valid := eventErr == nil && eventID > 0 &&
		userErr == nil && userID > 0 &&
		eventType != "" && !strings.ContainsAny(eventType, "\t\r\n") &&
		timeErr == nil && amountErr == nil
	return eventType, amount, valid
}

func main() {
	input := bufio.NewReader(os.Stdin)
	output := bufio.NewWriter(os.Stdout)
	var malformedRows int64

	for {
		line, readErr := input.ReadString('\n')
		if len(line) > 0 {
			eventType, amount, valid := parseEvent(line)
			if !valid {
				malformedRows++
			} else if _, err := fmt.Fprintf(output, "%s\t1\t%d\n", eventType, amount); err != nil {
				log.Fatal(err)
			}
		}

		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			log.Fatal(readErr)
		}
	}

	if err := output.Flush(); err != nil {
		log.Fatal(err)
	}
	if malformedRows > 0 {
		fmt.Fprintf(os.Stderr, "reporter:counter:Events,MalformedRows,%d\n", malformedRows)
	}
}
