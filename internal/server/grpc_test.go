package server

import (
	"testing"
	"time"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

func TestValidateInstruments(t *testing.T) {
	tests := []struct {
		name    string
		raw     []string
		want    []domain.Instrument
		wantErr bool
	}{
		{
			name: "valid single",
			raw:  []string{"BTC-USDT"},
			want: []domain.Instrument{domain.BTCUSDT},
		},
		{
			name: "valid multiple",
			raw:  []string{"BTC-USDT", "ETH-USDT", "SOL-USDT"},
			want: []domain.Instrument{domain.BTCUSDT, domain.ETHUSDT, domain.SOLUSDT},
		},
		{
			name: "accepts exchange formats",
			raw:  []string{"btcusdt", "ETHUSDT"},
			want: []domain.Instrument{domain.BTCUSDT, domain.ETHUSDT},
		},
		{
			name:    "empty list",
			raw:     []string{},
			wantErr: true,
		},
		{
			name:    "nil list",
			raw:     nil,
			wantErr: true,
		},
		{
			name:    "unsupported instrument",
			raw:     []string{"BTC-USDT", "DOGE-USDT"},
			wantErr: true,
		},
		{
			name:    "garbage input",
			raw:     []string{"xyz"},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := validateInstruments(tt.raw)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("got %d instruments, want %d", len(got), len(tt.want))
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("got[%d] = %v, want %v", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestCandleToProto(t *testing.T) {
	now := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)
	closeTime := now.Add(5 * time.Second)

	c := domain.Candle{
		Instrument: domain.BTCUSDT,
		Open:       100.5,
		High:       110.0,
		Low:        95.0,
		Close:      105.0,
		Volume:     42.5,
		OpenTime:   now,
		CloseTime:  closeTime,
		IsClosed:   true,
	}

	resp := candleToProto(c)

	if resp.Instrument != "BTC-USDT" {
		t.Errorf("Instrument = %q, want %q", resp.Instrument, "BTC-USDT")
	}
	if resp.Open != 100.5 {
		t.Errorf("Open = %f, want 100.5", resp.Open)
	}
	if resp.High != 110.0 {
		t.Errorf("High = %f, want 110.0", resp.High)
	}
	if resp.Low != 95.0 {
		t.Errorf("Low = %f, want 95.0", resp.Low)
	}
	if resp.Close != 105.0 {
		t.Errorf("Close = %f, want 105.0", resp.Close)
	}
	if resp.Volume != 42.5 {
		t.Errorf("Volume = %f, want 42.5", resp.Volume)
	}
	if !resp.OpenTime.AsTime().Equal(now) {
		t.Errorf("OpenTime = %v, want %v", resp.OpenTime.AsTime(), now)
	}
	if !resp.CloseTime.AsTime().Equal(closeTime) {
		t.Errorf("CloseTime = %v, want %v", resp.CloseTime.AsTime(), closeTime)
	}
	if !resp.IsClosed {
		t.Error("IsClosed = false, want true")
	}
}

func TestCandleToProto_PartialCandle(t *testing.T) {
	c := domain.Candle{
		Instrument: domain.ETHUSDT,
		Open:       50,
		High:       55,
		Low:        48,
		Close:      52,
		Volume:     10,
		IsClosed:   false,
	}

	resp := candleToProto(c)

	if resp.IsClosed {
		t.Error("IsClosed = true, want false for partial candle")
	}
	if resp.Instrument != "ETH-USDT" {
		t.Errorf("Instrument = %q, want %q", resp.Instrument, "ETH-USDT")
	}
}
