package event

import "time"

const (
	Topic    = "events"
	TopicDLT = "events.dlt"
)

var Types = []string{"page_view", "add_to_cart", "purchase"}

type Event struct {
	EventID    string    `json:"event_id"`
	UserID     string    `json:"user_id"`
	Type       string    `json:"type"`
	Seq        int64     `json:"seq"`
	ProducedAt time.Time `json:"produced_at"`
	Payload    Payload   `json:"payload"`
}

type Payload struct {
	ItemID int  `json:"item_id"`
	Poison bool `json:"poison,omitempty"`
}
