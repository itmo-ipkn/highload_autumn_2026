package model

import (
	"math/big"
	"time"
)

const Header = "event_id,user_id,type,produced_at,amount"

var (
	EventTypes = []string{
		"PAGE_VIEW",
		"BUTTON_CLICK",
		"SEARCH",
		"FORM_SUBMIT",
		"DOWNLOAD",
	}
)

type Event struct {
	ID         int64
	UserID     int64
	Type       string
	ProducedAt time.Time
	Amount     *big.Rat
}
