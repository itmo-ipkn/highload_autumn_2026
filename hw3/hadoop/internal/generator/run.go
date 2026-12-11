package generator

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"hadoop-mapreduce/internal/model"
)

const (
	baseEpoch      = int64(1767225600) // 2026-01-01T00:00:00Z
	usersCount     = int64(100_000)
	bytesInMiB     = 1024 * 1024
	secondsPerYear = 365 * 24 * 60 * 60
)

func Run(path string, targetMiB, badEvery int64) (err error) {
	if targetMiB <= 0 || badEvery < 0 {
		return fmt.Errorf("invalid input: targetMiB=%d, badEvery=%d", targetMiB, badEvery)
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := file.Close(); err == nil && closeErr != nil {
			err = closeErr
		}
	}()

	writer := bufio.NewWriterSize(file, bytesInMiB)
	header := model.Header + "\n"
	if _, err := writer.WriteString(header); err != nil {
		return err
	}

	targetBytes := targetMiB * bytesInMiB
	writtenBytes := int64(len(header))
	var rows, broken int64

	for writtenBytes < targetBytes {
		id := rows + 1
		var row string
		if badEvery > 0 && id%badEvery == 0 {
			row = fmt.Sprintf("broken-%d,no_user,UNKNOWN,no_time,no_number\n", id)
			broken++
		} else {
			userID := 1 + ((id * 37) % usersCount)
			typeName := model.EventTypes[(id-1)%int64(len(model.EventTypes))]
			ts := time.Unix(baseEpoch+(id%secondsPerYear), 0).UTC().Format(time.RFC3339)
			amount := (id * 7919) % 500000
			row = fmt.Sprintf("%d,%d,%s,%s,%d.%02d\n", id, userID, typeName, ts, amount/100, amount%100)
		}
		if _, err := writer.WriteString(row); err != nil {
			return err
		}
		writtenBytes += int64(len(row))
		rows++
	}
	if err := writer.Flush(); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	fmt.Printf("GENERATED path=%s bytes=%d mib=%.2f rows=%d deliberately_broken=%d\n",
		path, info.Size(), float64(info.Size())/bytesInMiB, rows, broken)
	return nil
}
