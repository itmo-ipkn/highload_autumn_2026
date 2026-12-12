package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"strconv"
)

const (
	targetBytes = 220 << 20
	badEvery    = 10000
)

var eventTypes = [...]string{"view", "click", "add_to_cart", "purchase", "refund"}

func generate(out io.Writer) error {
	writer := bufio.NewWriterSize(out, 1<<20)
	random := rand.New(rand.NewSource(42))
	line := make([]byte, 0, 96)
	var written, rows, malformed int64

	for written < targetBytes {
		rows++
		line = line[:0]
		if rows%badEvery == 0 {
			line = append(line, "broken,row\n"...)
			malformed++
		} else {
			kind := random.Intn(len(eventTypes))
			amount := random.Int63n(250000)
			if kind < 2 {
				amount = 0
			} else if eventTypes[kind] == "refund" && amount != 0 {
				amount = -amount
			}

			line = strconv.AppendInt(line, rows, 10)
			line = append(line, ',')
			line = strconv.AppendInt(line, int64(random.Intn(100000)+1), 10)
			line = append(line, ',')
			line = append(line, eventTypes[kind]...)
			line = append(line, ',')
			line = strconv.AppendInt(line, 1795737600+rows%2592000, 10)
			line = append(line, ',')
			if amount < 0 {
				line = append(line, '-')
				amount = -amount
			}
			line = strconv.AppendInt(line, amount/100, 10)
			line = append(line, '.', byte('0'+amount/10%10), byte('0'+amount%10), '\n')
		}
		n, err := writer.Write(line)
		if err != nil {
			return err
		}
		written += int64(n)
	}

	if err := writer.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "Generated %d bytes, %d rows, %d malformed rows\n", written, rows, malformed)
	return nil
}

func main() {
	log.SetFlags(0)
	if len(os.Args) != 1 {
		log.Fatal("Usage: generate-events > events.csv")
	}
	if err := generate(os.Stdout); err != nil {
		log.Fatal(err)
	}
}
