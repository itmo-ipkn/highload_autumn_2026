package main

import (
	"bufio"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var eventTypes = []string{"add_to_cart", "click", "purchase", "refund", "view"}
var moneyPattern = regexp.MustCompile(`^-?[0-9]{1,9}\.[0-9]{2}$`)

type total struct {
	count int64
	cents int64
}

func parseEvent(line string) (string, int64, error) {
	fields := strings.Split(line, ",")
	if len(fields) != 5 {
		return "", 0, fmt.Errorf("expected five fields")
	}
	for _, field := range fields[:2] {
		id, err := strconv.ParseUint(field, 10, 64)
		if err != nil || id == 0 {
			return "", 0, fmt.Errorf("invalid ID")
		}
	}
	validType := false
	for _, kind := range eventTypes {
		validType = validType || fields[2] == kind
	}
	if !validType {
		return "", 0, fmt.Errorf("unknown event type")
	}
	if _, err := time.Parse(time.RFC3339, fields[3]); err != nil {
		return "", 0, err
	}
	if !moneyPattern.MatchString(fields[4]) {
		return "", 0, fmt.Errorf("amount must have exactly two decimal places")
	}
	cents, err := strconv.ParseInt(strings.Replace(fields[4], ".", "", 1), 10, 64)
	return fields[2], cents, err
}

func mapEvents(input io.Reader, output, counters io.Writer) error {
	writer := bufio.NewWriter(output)
	scanner := bufio.NewScanner(input)
	var badRows int64
	for scanner.Scan() {
		kind, cents, err := parseEvent(scanner.Text())
		if err != nil {
			badRows++
			continue
		}
		if _, err := fmt.Fprintf(writer, "%s\t1\t%d\n", kind, cents); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(counters, "reporter:counter:Events,BadRows,%d\n", badRows); err != nil {
		return err
	}
	return writer.Flush()
}

func reduceEvents(input io.Reader, output io.Writer) error {
	writer := bufio.NewWriter(output)
	scanner := bufio.NewScanner(input)
	key := ""
	var sum total
	flush := func() error {
		if key == "" {
			return nil
		}
		_, err := fmt.Fprintf(writer, "%s\t%d\t%d\n", key, sum.count, sum.cents)
		return err
	}
	for scanner.Scan() {
		fields := strings.Split(scanner.Text(), "\t")
		if len(fields) != 3 {
			return fmt.Errorf("invalid intermediate record: %q", scanner.Text())
		}
		count, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return err
		}
		cents, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil {
			return err
		}
		if fields[0] != key {
			if err := flush(); err != nil {
				return err
			}
			key, sum = fields[0], total{}
		}
		sum.count += count
		sum.cents += cents
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	return writer.Flush()
}

func generate(directory string, targetBytes int64) error {
	if err := os.MkdirAll(directory, 0755); err != nil {
		return err
	}
	file, err := os.Create(filepath.Join(directory, "events.csv"))
	if err != nil {
		return err
	}
	defer file.Close()
	hash := sha256.New()
	writer := bufio.NewWriterSize(io.MultiWriter(file, hash), 1<<20)
	totals := make(map[string]total)
	var size, rows, badRows int64
	start := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	for size < targetBytes {
		rows++
		line := "broken,row\n"
		if rows%10000 == 0 {
			badRows++
		} else {
			kind := eventTypes[(rows-1)%int64(len(eventTypes))]
			cents := rows%100000 + 1
			if kind == "view" || kind == "click" {
				cents = 0
			}
			amount := fmt.Sprintf("%d.%02d", cents/100, cents%100)
			if kind == "refund" {
				amount, cents = "-"+amount, -cents
			}
			line = fmt.Sprintf("%d,%d,%s,%s,%s\n", rows, rows%100000+1, kind,
				start.Add(time.Duration(rows%(90*86400))*time.Second).Format(time.RFC3339), amount)
			sum := totals[kind]
			sum.count++
			sum.cents += cents
			totals[kind] = sum
		}
		n, err := writer.WriteString(line)
		if err != nil {
			return err
		}
		size += int64(n)
	}
	if err := writer.Flush(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	var expected strings.Builder
	for _, kind := range eventTypes {
		sum := totals[kind]
		fmt.Fprintf(&expected, "%s\t%d\t%d\n", kind, sum.count, sum.cents)
	}
	if err := os.WriteFile(filepath.Join(directory, "expected.tsv"), []byte(expected.String()), 0644); err != nil {
		return err
	}
	metadata := fmt.Sprintf("BYTES=%d\nROWS=%d\nVALID_ROWS=%d\nBAD_ROWS=%d\nSHA256=%x\n",
		size, rows, rows-badRows, badRows, hash.Sum(nil))
	if err := os.WriteFile(filepath.Join(directory, "metadata.env"), []byte(metadata), 0644); err != nil {
		return err
	}
	fmt.Print(metadata)
	return nil
}

func main() {
	var err error
	if len(os.Args) < 2 {
		err = fmt.Errorf("usage: events map|reduce|generate DIRECTORY [SIZE_MIB]")
	} else {
		switch os.Args[1] {
		case "map":
			err = mapEvents(os.Stdin, os.Stdout, os.Stderr)
		case "reduce":
			err = reduceEvents(os.Stdin, os.Stdout)
		case "generate":
			if len(os.Args) < 3 {
				err = fmt.Errorf("generate requires a directory")
				break
			}
			size := int64(200)
			if len(os.Args) == 4 {
				size, err = strconv.ParseInt(os.Args[3], 10, 32)
			}
			if err == nil && (size < 1 || size > 10240) {
				err = fmt.Errorf("SIZE_MIB must be between 1 and 10240")
			}
			if err == nil {
				err = generate(os.Args[2], size<<20)
			}
		default:
			err = fmt.Errorf("unknown mode: %s", os.Args[1])
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
