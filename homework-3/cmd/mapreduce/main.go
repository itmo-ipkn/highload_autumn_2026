package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: mapreduce map|reduce")
	}
	out := bufio.NewWriter(os.Stdout)
	var err error
	switch os.Args[1] {
	case "map":
		var malformed int
		malformed, err = mapEvents(os.Stdin, out)
		fmt.Fprintf(os.Stderr, "reporter:counter:Events,Malformed records,%d\n", malformed)
	case "reduce":
		err = reduceEvents(os.Stdin, out)
	default:
		log.Fatalf("unknown mode %q", os.Args[1])
	}
	if err != nil {
		log.Fatal(err)
	}
	if err := out.Flush(); err != nil {
		log.Fatal(err)
	}
}

func mapEvents(in io.Reader, out io.Writer) (malformed int, err error) {
	scanner := bufio.NewScanner(in)
	for scanner.Scan() {
		fields := strings.Split(scanner.Text(), ",")
		if len(fields) != 5 || fields[2] == "" {
			malformed++
			continue
		}
		amount, err := parseCents(fields[4])
		if err != nil {
			malformed++
			continue
		}
		if _, err := fmt.Fprintf(out, "%s\t1\t%s\n", fields[2], formatCents(amount)); err != nil {
			return malformed, err
		}
	}
	return malformed, scanner.Err()
}

func reduceEvents(in io.Reader, out io.Writer) error {
	var current string
	var count, amount int64

	flush := func() error {
		if current == "" {
			return nil
		}
		_, err := fmt.Fprintf(out, "%s\t%d\t%s\n", current, count, formatCents(amount))
		return err
	}

	scanner := bufio.NewScanner(in)
	for scanner.Scan() {
		fields := strings.Split(scanner.Text(), "\t")
		if len(fields) != 3 {
			return fmt.Errorf("unexpected line %q", scanner.Text())
		}
		n, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return err
		}
		cents, err := parseCents(fields[2])
		if err != nil {
			return err
		}
		if fields[0] != current {
			if err := flush(); err != nil {
				return err
			}
			current, count, amount = fields[0], 0, 0
		}
		count += n
		amount += cents
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return flush()
}

func parseCents(s string) (int64, error) {
	units, fraction, ok := strings.Cut(s, ".")
	if !ok || len(fraction) != 2 {
		return 0, fmt.Errorf("invalid amount %q", s)
	}
	cents, err := strconv.ParseUint(units+fraction, 10, 63)
	return int64(cents), err
}

func formatCents(cents int64) string {
	return fmt.Sprintf("%d.%02d", cents/100, cents%100)
}
