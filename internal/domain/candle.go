package domain

import "time"

// Candle holds the OHLC aggregation state for a single instrument over one
// time interval.
type Candle struct {
	Instrument Instrument
	Open       float64
	High       float64
	Low        float64
	Close      float64
	Volume     float64
	OpenTime   time.Time
	CloseTime  time.Time
	IsClosed   bool
	tradeCount int
}

// Apply updates the candle with an incoming trade.
// The first trade sets O/H/L/C; subsequent trades adjust H/L/C and
// accumulate volume.
func (c *Candle) Apply(t Trade) {
	price := t.Price
	c.Volume += t.Quantity

	if c.tradeCount == 0 {
		c.Open = price
		c.High = price
		c.Low = price
	} else {
		if price > c.High {
			c.High = price
		}
		if price < c.Low {
			c.Low = price
		}
	}

	c.Close = price
	c.tradeCount++
}

// TradeCount returns the number of trades that have been applied.
func (c *Candle) TradeCount() int { return c.tradeCount }

// Empty reports whether no trades have been applied yet.
func (c *Candle) Empty() bool { return c.tradeCount == 0 }

// NewCandle creates a fresh candle for the given instrument and interval
// boundaries.
func NewCandle(inst Instrument, openTime, closeTime time.Time) *Candle {
	return &Candle{
		Instrument: inst,
		OpenTime:   openTime,
		CloseTime:  closeTime,
	}
}
