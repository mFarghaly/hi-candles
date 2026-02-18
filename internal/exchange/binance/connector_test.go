package binance

import (
	"log/slog"
	"testing"
	"time"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

func TestBuildURL(t *testing.T) {
	tests := []struct {
		name        string
		instruments []domain.Instrument
		want        string
	}{
		{
			name:        "single instrument",
			instruments: []domain.Instrument{domain.BTCUSDT},
			want:        "wss://stream.binance.com:9443/stream?streams=btcusdt@trade",
		},
		{
			name:        "all instruments",
			instruments: []domain.Instrument{domain.BTCUSDT, domain.ETHUSDT, domain.SOLUSDT},
			want:        "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/solusdt@trade",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := buildURL(tt.instruments)
			if got != tt.want {
				t.Errorf("buildURL() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestToSymbol(t *testing.T) {
	tests := []struct {
		inst domain.Instrument
		want string
	}{
		{domain.BTCUSDT, "btcusdt"},
		{domain.ETHUSDT, "ethusdt"},
		{domain.SOLUSDT, "solusdt"},
	}
	for _, tt := range tests {
		t.Run(string(tt.inst), func(t *testing.T) {
			if got := toSymbol(tt.inst); got != tt.want {
				t.Errorf("toSymbol(%q) = %q, want %q", tt.inst, got, tt.want)
			}
		})
	}
}

func TestParseCombinedMessage(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    domain.Trade
		wantErr bool
	}{
		{
			name: "valid BTC trade",
			raw:  `{"stream":"btcusdt@trade","data":{"e":"trade","E":1672515782136,"s":"BTCUSDT","t":12345,"p":"42000.50","q":"0.123","T":1672515782136,"m":true,"M":true}}`,
			want: domain.Trade{
				Instrument: domain.BTCUSDT,
				Price:      42000.50,
				Quantity:   0.123,
				Timestamp:  time.UnixMilli(1672515782136),
				Exchange:   "binance",
			},
		},
		{
			name: "valid ETH trade",
			raw:  `{"stream":"ethusdt@trade","data":{"e":"trade","E":1672515782136,"s":"ETHUSDT","t":99,"p":"2500.00","q":"1.5","T":1672515780000,"m":false,"M":true}}`,
			want: domain.Trade{
				Instrument: domain.ETHUSDT,
				Price:      2500.0,
				Quantity:   1.5,
				Timestamp:  time.UnixMilli(1672515780000),
				Exchange:   "binance",
			},
		},
		{
			name:    "invalid JSON",
			raw:     `not json`,
			wantErr: true,
		},
		{
			name:    "invalid price",
			raw:     `{"stream":"btcusdt@trade","data":{"s":"BTCUSDT","p":"abc","q":"1","T":1000}}`,
			wantErr: true,
		},
		{
			name:    "invalid quantity",
			raw:     `{"stream":"btcusdt@trade","data":{"s":"BTCUSDT","p":"100","q":"xyz","T":1000}}`,
			wantErr: true,
		},
		{
			name:    "unknown symbol",
			raw:     `{"stream":"dogeusdt@trade","data":{"s":"DOGEUSDT","p":"0.1","q":"100","T":1000}}`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseCombinedMessage([]byte(tt.raw))
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Instrument != tt.want.Instrument {
				t.Errorf("Instrument = %v, want %v", got.Instrument, tt.want.Instrument)
			}
			if got.Price != tt.want.Price {
				t.Errorf("Price = %f, want %f", got.Price, tt.want.Price)
			}
			if got.Quantity != tt.want.Quantity {
				t.Errorf("Quantity = %f, want %f", got.Quantity, tt.want.Quantity)
			}
			if !got.Timestamp.Equal(tt.want.Timestamp) {
				t.Errorf("Timestamp = %v, want %v", got.Timestamp, tt.want.Timestamp)
			}
			if got.Exchange != tt.want.Exchange {
				t.Errorf("Exchange = %q, want %q", got.Exchange, tt.want.Exchange)
			}
		})
	}
}

func TestConnectorName(t *testing.T) {
	c := New(noopLogger())
	if c.Name() != "binance" {
		t.Errorf("Name() = %q, want %q", c.Name(), "binance")
	}
}

func noopLogger() *slog.Logger {
	return slog.Default()
}
