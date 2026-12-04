package aggregator

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"math/big"
	"strconv"
	"strings"
)

const (
	initialScannerBufSize = 64 * 1024
	maxScannerTokenSize   = 1024 * 1024
)

type total struct {
	count  int64
	amount *big.Rat
}

func Run(input io.Reader, output io.Writer, final bool) error {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, initialScannerBufSize), maxScannerTokenSize)
	totals := make(map[string]*total)
	lineNumber := 0

	for scanner.Scan() {
		lineNumber++
		line := strings.TrimSuffix(scanner.Text(), "\r")
		parts := strings.SplitN(line, "\t", 3)
		if len(parts) != 3 || strings.TrimSpace(parts[0]) == "" {
			return fmt.Errorf("invalid row at line %d", lineNumber)
		}

		count, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || count < 0 {
			return fmt.Errorf("invalid count at line %d: %q", lineNumber, parts[1])
		}
		amount, ok := new(big.Rat).SetString(parts[2])
		if !ok {
			return fmt.Errorf("invalid amount at line %d: %q", lineNumber, parts[2])
		}

		current, exists := totals[parts[0]]
		if !exists {
			current = &total{amount: new(big.Rat)}
			totals[parts[0]] = current
		}
		if count > math.MaxInt64-current.count {
			return fmt.Errorf("count overflow for %q", parts[0])
		}
		current.count += count
		current.amount.Add(current.amount, amount)
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read stream: %w", err)
	}

	writer := bufio.NewWriter(output)
	for key, current := range totals {
		amount := current.amount.RatString()
		if final {
			amount = current.amount.FloatString(2)
		}
		if _, err := fmt.Fprintf(writer, "%s\t%d\t%s\n", key, current.count, amount); err != nil {
			return fmt.Errorf("write aggregate row: %w", err)
		}
	}
	return writer.Flush()
}
