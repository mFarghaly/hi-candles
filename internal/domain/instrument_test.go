package domain

import (
	"testing"
)

func TestInstrument_Valid(t *testing.T) {
	tests := []struct {
		inst Instrument
		want bool
	}{
		{BTCUSDT, true},
		{ETHUSDT, true},
		{SOLUSDT, true},
		{Instrument("DOGE-USDT"), false},
		{Instrument(""), false},
	}
	for _, tt := range tests {
		t.Run(string(tt.inst), func(t *testing.T) {
			if got := tt.inst.Valid(); got != tt.want {
				t.Errorf("Instrument(%q).Valid() = %v, want %v", tt.inst, got, tt.want)
			}
		})
	}
}

func TestParseInstrument(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    Instrument
		wantErr bool
	}{
		// Canonical form
		{name: "canonical BTC-USDT", raw: "BTC-USDT", want: BTCUSDT},
		{name: "canonical ETH-USDT", raw: "ETH-USDT", want: ETHUSDT},
		{name: "canonical SOL-USDT", raw: "SOL-USDT", want: SOLUSDT},

		// Lowercase with hyphen (e.g. user input)
		{name: "lowercase btc-usdt", raw: "btc-usdt", want: BTCUSDT},

		// Compact uppercase (Bybit style)
		{name: "compact BTCUSDT", raw: "BTCUSDT", want: BTCUSDT},
		{name: "compact ETHUSDT", raw: "ETHUSDT", want: ETHUSDT},
		{name: "compact SOLUSDT", raw: "SOLUSDT", want: SOLUSDT},

		// Compact lowercase (Binance style)
		{name: "binance btcusdt", raw: "btcusdt", want: BTCUSDT},
		{name: "binance ethusdt", raw: "ethusdt", want: ETHUSDT},
		{name: "binance solusdt", raw: "solusdt", want: SOLUSDT},

		// Whitespace trimming
		{name: "trimmed", raw: "  BTC-USDT  ", want: BTCUSDT},

		// Unsupported
		{name: "unsupported", raw: "DOGE-USDT", wantErr: true},
		{name: "empty", raw: "", wantErr: true},
		{name: "garbage", raw: "xyz", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseInstrument(tt.raw)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("ParseInstrument(%q) expected error, got %v", tt.raw, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseInstrument(%q) unexpected error: %v", tt.raw, err)
			}
			if got != tt.want {
				t.Errorf("ParseInstrument(%q) = %v, want %v", tt.raw, got, tt.want)
			}
		})
	}
}

func TestSupportedInstruments(t *testing.T) {
	instruments := SupportedInstruments()
	if len(instruments) != 3 {
		t.Fatalf("expected 3 supported instruments, got %d", len(instruments))
	}

	seen := make(map[Instrument]bool)
	for _, inst := range instruments {
		if !inst.Valid() {
			t.Errorf("SupportedInstruments() returned invalid instrument: %v", inst)
		}
		seen[inst] = true
	}
	for _, want := range []Instrument{BTCUSDT, ETHUSDT, SOLUSDT} {
		if !seen[want] {
			t.Errorf("SupportedInstruments() missing %v", want)
		}
	}
}
