package reader

import (
	"encoding/csv"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"hadoop-mapreduce/internal/model"
)

const (
	numberOfFileds = 5
)

func Parse(line string) (model.Event, error) {
	reader := csv.NewReader(strings.NewReader(line))
	reader.FieldsPerRecord = numberOfFileds
	reader.TrimLeadingSpace = true
	record, err := reader.Read()
	if err != nil {
		return model.Event{}, fmt.Errorf("parse CSV: %w", err)
	}

	id, err := strconv.ParseInt(strings.TrimSpace(record[0]), 10, 64)
	if err != nil {
		return model.Event{}, fmt.Errorf("invalid event_id: %w", err)
	}
	userID, err := strconv.ParseInt(strings.TrimSpace(record[1]), 10, 64)
	if err != nil {
		return model.Event{}, fmt.Errorf("invalid user_id: %w", err)
	}

	eventType := strings.TrimSpace(record[2])
	if eventType == "" || strings.ContainsAny(eventType, "\t\r\n") {
		return model.Event{}, fmt.Errorf("event type is empty or contains a control separator")
	}

	producedAt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(record[3]))
	if err != nil {
		return model.Event{}, fmt.Errorf("invalid produced_at: %w", err)
	}

	amount, ok := new(big.Rat).SetString(strings.TrimSpace(record[4]))
	if !ok {
		return model.Event{}, fmt.Errorf("invalid amount %q", record[4])
	}

	return model.Event{
		ID:         id,
		UserID:     userID,
		Type:       eventType,
		ProducedAt: producedAt,
		Amount:     amount,
	}, nil
}
