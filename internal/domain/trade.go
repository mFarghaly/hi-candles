package domain

import "time"

// Trade represents a single normalised trade from any exchange.
type Trade struct {
	Instrument Instrument
	Price      float64
	Quantity   float64
	Timestamp  time.Time
	Exchange   string
}
