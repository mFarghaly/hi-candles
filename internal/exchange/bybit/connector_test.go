package bybit

import (
	"log/slog"
	"testing"
	"time"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

func TestBuildArgs(t *testing.T) {
	tests := []struct {
		name        string
		instruments []domain.Instrument
		want        []string
	}{
		{
			name:        "single instrument",
			instruments: []domain.Instrument{domain.BTCUSDT},
			want:        []string{"publicTrade.BTCUSDT"},
		},
		{
			name:        "all instruments",
			instruments: []domain.Instrument{domain.BTCUSDT, domain.ETHUSDT, domain.SOLUSDT},
			want:        []string{"publicTrade.BTCUSDT", "publicTrade.ETHUSDT", "publicTrade.SOLUSDT"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := buildArgs(tt.instruments)
			if len(got) != len(tt.want) {
				t.Fatalf("buildArgs() len = %d, want %d", len(got), len(tt.want))
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("buildArgs()[%d] = %q, want %q", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestToSymbol(t *testing.T) {
	tests := []struct {
		inst domain.Instrument
		want string
	}{
		{domain.BTCUSDT, "BTCUSDT"},
		{domain.ETHUSDT, "ETHUSDT"},
		{domain.SOLUSDT, "SOLUSDT"},
	}
	for _, tt := range tests {
		t.Run(string(tt.inst), func(t *testing.T) {
			if got := toSymbol(tt.inst); got != tt.want {
				t.Errorf("toSymbol(%q) = %q, want %q", tt.inst, got, tt.want)
			}
		})
	}
}

func TestParseMessage(t *testing.T) {
	tests := []struct {
		name      string
		raw       string
		wantCount int
		wantFirst domain.Trade
		wantErr   bool
	}{
		{
			name:      "single trade",
			raw:       `{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1672304486868,"data":[{"T":1672304486865,"s":"BTCUSDT","S":"Buy","v":"0.001","p":"16578.50","L":"PlusTick","i":"abc","BT":false}]}`,
			wantCount: 1,
			wantFirst: domain.Trade{
				Instrument: domain.BTCUSDT,
				Price:      16578.50,
				Quantity:   0.001,
				Timestamp:  time.UnixMilli(1672304486865),
				Exchange:   "bybit",
			},
		},
		{
			name:      "multiple trades in one message",
			raw:       `{"topic":"publicTrade.ETHUSDT","type":"snapshot","ts":1672304486868,"data":[{"T":1000,"s":"ETHUSDT","S":"Buy","v":"1.0","p":"2500.00"},{"T":2000,"s":"ETHUSDT","S":"Sell","v":"0.5","p":"2501.00"}]}`,
			wantCount: 2,
			wantFirst: domain.Trade{
				Instrument: domain.ETHUSDT,
				Price:      2500.00,
				Quantity:   1.0,
				Timestamp:  time.UnixMilli(1000),
				Exchange:   "bybit",
			},
		},
		{
			name:    "subscribe ack (no topic)",
			raw:     `{"success":true,"ret_msg":"subscribe","op":"subscribe","conn_id":"abc"}`,
			wantErr: true,
		},
		{
			name:    "pong response",
			raw:     `{"success":true,"ret_msg":"pong","op":"pong","conn_id":"abc"}`,
			wantErr: true,
		},
		{
			name:    "invalid JSON",
			raw:     `not json`,
			wantErr: true,
		},
		{
			name:    "unknown symbol",
			raw:     `{"topic":"publicTrade.DOGEUSDT","type":"snapshot","ts":1000,"data":[{"T":1000,"s":"DOGEUSDT","S":"Buy","v":"100","p":"0.1"}]}`,
			wantErr: true,
		},
		{
			name:    "invalid price",
			raw:     `{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1000,"data":[{"T":1000,"s":"BTCUSDT","S":"Buy","v":"1","p":"abc"}]}`,
			wantErr: true,
		},
		{
			name:    "invalid quantity",
			raw:     `{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1000,"data":[{"T":1000,"s":"BTCUSDT","S":"Buy","v":"xyz","p":"100"}]}`,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseMessage([]byte(tt.raw))
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %d trades", len(got))
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(got) != tt.wantCount {
				t.Fatalf("got %d trades, want %d", len(got), tt.wantCount)
			}
			first := got[0]
			if first.Instrument != tt.wantFirst.Instrument {
				t.Errorf("Instrument = %v, want %v", first.Instrument, tt.wantFirst.Instrument)
			}
			if first.Price != tt.wantFirst.Price {
				t.Errorf("Price = %f, want %f", first.Price, tt.wantFirst.Price)
			}
			if first.Quantity != tt.wantFirst.Quantity {
				t.Errorf("Quantity = %f, want %f", first.Quantity, tt.wantFirst.Quantity)
			}
			if !first.Timestamp.Equal(tt.wantFirst.Timestamp) {
				t.Errorf("Timestamp = %v, want %v", first.Timestamp, tt.wantFirst.Timestamp)
			}
			if first.Exchange != tt.wantFirst.Exchange {
				t.Errorf("Exchange = %q, want %q", first.Exchange, tt.wantFirst.Exchange)
			}
		})
	}
}

func TestConnectorName(t *testing.T) {
	c := New(slog.Default())
	if c.Name() != "bybit" {
		t.Errorf("Name() = %q, want %q", c.Name(), "bybit")
	}
}
