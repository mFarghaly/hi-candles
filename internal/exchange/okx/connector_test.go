package okx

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
		want        []channelArg
	}{
		{
			name:        "single instrument",
			instruments: []domain.Instrument{domain.BTCUSDT},
			want:        []channelArg{{Channel: "trades", InstID: "BTC-USDT"}},
		},
		{
			name:        "all instruments",
			instruments: []domain.Instrument{domain.BTCUSDT, domain.ETHUSDT, domain.SOLUSDT},
			want: []channelArg{
				{Channel: "trades", InstID: "BTC-USDT"},
				{Channel: "trades", InstID: "ETH-USDT"},
				{Channel: "trades", InstID: "SOL-USDT"},
			},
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
					t.Errorf("buildArgs()[%d] = %+v, want %+v", i, got[i], tt.want[i])
				}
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
			name:      "valid BTC trade",
			raw:       `{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","tradeId":"130639474","px":"42219.9","sz":"0.12060306","side":"buy","ts":"1630048897897","count":"3"}]}`,
			wantCount: 1,
			wantFirst: domain.Trade{
				Instrument: domain.BTCUSDT,
				Price:      42219.9,
				Quantity:   0.12060306,
				Timestamp:  time.UnixMilli(1630048897897),
				Exchange:   "okx",
			},
		},
		{
			name:      "multiple trades in one message",
			raw:       `{"arg":{"channel":"trades","instId":"ETH-USDT"},"data":[{"instId":"ETH-USDT","tradeId":"1","px":"2500.00","sz":"1.0","side":"buy","ts":"1000"},{"instId":"ETH-USDT","tradeId":"2","px":"2501.00","sz":"0.5","side":"sell","ts":"2000"}]}`,
			wantCount: 2,
			wantFirst: domain.Trade{
				Instrument: domain.ETHUSDT,
				Price:      2500.00,
				Quantity:   1.0,
				Timestamp:  time.UnixMilli(1000),
				Exchange:   "okx",
			},
		},
		{
			name:    "subscribe ack",
			raw:     `{"event":"subscribe","arg":{"channel":"trades","instId":"BTC-USDT"},"connId":"abc"}`,
			wantErr: true,
		},
		{
			name:    "error event",
			raw:     `{"event":"error","code":"60012","msg":"Invalid request","connId":"abc"}`,
			wantErr: true,
		},
		{
			name:    "invalid JSON",
			raw:     `not json`,
			wantErr: true,
		},
		{
			name:    "unknown symbol",
			raw:     `{"arg":{"channel":"trades","instId":"DOGE-USDT"},"data":[{"instId":"DOGE-USDT","px":"0.1","sz":"100","side":"buy","ts":"1000"}]}`,
			wantErr: true,
		},
		{
			name:    "invalid price",
			raw:     `{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","px":"abc","sz":"1","side":"buy","ts":"1000"}]}`,
			wantErr: true,
		},
		{
			name:    "invalid size",
			raw:     `{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","px":"100","sz":"xyz","side":"buy","ts":"1000"}]}`,
			wantErr: true,
		},
		{
			name:    "invalid timestamp",
			raw:     `{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","px":"100","sz":"1","side":"buy","ts":"not_a_number"}]}`,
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
	if c.Name() != "okx" {
		t.Errorf("Name() = %q, want %q", c.Name(), "okx")
	}
}
