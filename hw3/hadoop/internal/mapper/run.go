package mapper

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"hadoop-mapreduce/internal/model"
	"hadoop-mapreduce/internal/reader"
)

func Run() error {
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	writer := bufio.NewWriter(os.Stdout)
	for scanner.Scan() {
		line := strings.TrimSuffix(scanner.Text(), "\r")
		if line == "" || line == model.Header {
			continue
		}
		event, err := reader.Parse(line)
		if err != nil {
			if _, writeErr := fmt.Fprintln(os.Stderr, "reporter:counter:Events,BAD_RECORDS,1"); writeErr != nil {
				return writeErr
			}
			continue
		}
		if _, err := fmt.Fprintf(writer, "%s\t1\t%s\n", event.Type, event.Amount.RatString()); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read CSV input: %w", err)
	}
	return writer.Flush()
}
