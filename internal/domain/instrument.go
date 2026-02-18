package domain

import (
	"fmt"
	"strings"
)

// Instrument is the canonical identifier for a trading pair (e.g. "BTC-USDT").
type Instrument string

const (
	BTCUSDT Instrument = "BTC-USDT"
	ETHUSDT Instrument = "ETH-USDT"
	SOLUSDT Instrument = "SOL-USDT"
)

var supported = map[Instrument]struct{}{
	BTCUSDT: {},
	ETHUSDT: {},
	SOLUSDT: {},
}

// normalisation lookup: maps every known alias (lowercase, no separator)
// to the canonical Instrument.
var aliases map[string]Instrument

func init() {
	aliases = make(map[string]Instrument, len(supported)*2)
	for inst := range supported {
		canon := string(inst)
		base, quote, _ := strings.Cut(canon, "-")

		// "BTC-USDT", "btc-usdt"
		aliases[strings.ToLower(canon)] = inst
		// "BTCUSDT", "btcusdt"
		compact := base + quote
		aliases[strings.ToLower(compact)] = inst
	}
}

// Valid reports whether the instrument is one of the supported trading pairs.
func (i Instrument) Valid() bool {
	_, ok := supported[i]
	return ok
}

func (i Instrument) String() string { return string(i) }

// ParseInstrument normalises an exchange-specific symbol string into a
// canonical Instrument. It accepts formats like "BTC-USDT", "btcusdt",
// "BTCUSDT", "btc-usdt", etc.
// Returns an error if the symbol cannot be mapped to a supported instrument.
func ParseInstrument(raw string) (Instrument, error) {
	key := strings.ToLower(strings.TrimSpace(raw))
	if inst, ok := aliases[key]; ok {
		return inst, nil
	}
	return "", fmt.Errorf("unsupported instrument: %q", raw)
}

// SupportedInstruments returns a copy of all supported instruments.
func SupportedInstruments() []Instrument {
	out := make([]Instrument, 0, len(supported))
	for inst := range supported {
		out = append(out, inst)
	}
	return out
}
