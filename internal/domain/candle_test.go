package domain

import (
	"testing"
	"time"
)

func TestCandle_Empty(t *testing.T) {
	c := NewCandle(BTCUSDT, time.Now(), time.Now().Add(5*time.Second))
	if !c.Empty() {
		t.Fatal("new candle should be empty")
	}
	if c.TradeCount() != 0 {
		t.Fatalf("new candle trade count = %d, want 0", c.TradeCount())
	}
}

func TestCandle_SingleTrade(t *testing.T) {
	now := time.Now()
	c := NewCandle(BTCUSDT, now, now.Add(5*time.Second))

	c.Apply(Trade{Price: 100.0, Quantity: 1.5})

	if c.Empty() {
		t.Fatal("candle should not be empty after applying a trade")
	}
	if c.TradeCount() != 1 {
		t.Fatalf("trade count = %d, want 1", c.TradeCount())
	}
	if c.Open != 100.0 {
		t.Errorf("Open = %f, want 100.0", c.Open)
	}
	if c.High != 100.0 {
		t.Errorf("High = %f, want 100.0", c.High)
	}
	if c.Low != 100.0 {
		t.Errorf("Low = %f, want 100.0", c.Low)
	}
	if c.Close != 100.0 {
		t.Errorf("Close = %f, want 100.0", c.Close)
	}
	if c.Volume != 1.5 {
		t.Errorf("Volume = %f, want 1.5", c.Volume)
	}
}

func TestCandle_MultipleTrades(t *testing.T) {
	now := time.Now()
	c := NewCandle(ETHUSDT, now, now.Add(5*time.Second))

	trades := []Trade{
		{Price: 50.0, Quantity: 1.0},
		{Price: 55.0, Quantity: 2.0},
		{Price: 45.0, Quantity: 0.5},
		{Price: 52.0, Quantity: 1.0},
	}
	for _, tr := range trades {
		c.Apply(tr)
	}

	if c.TradeCount() != 4 {
		t.Fatalf("trade count = %d, want 4", c.TradeCount())
	}
	if c.Open != 50.0 {
		t.Errorf("Open = %f, want 50.0 (first trade)", c.Open)
	}
	if c.High != 55.0 {
		t.Errorf("High = %f, want 55.0", c.High)
	}
	if c.Low != 45.0 {
		t.Errorf("Low = %f, want 45.0", c.Low)
	}
	if c.Close != 52.0 {
		t.Errorf("Close = %f, want 52.0 (last trade)", c.Close)
	}
	wantVol := 1.0 + 2.0 + 0.5 + 1.0
	if c.Volume != wantVol {
		t.Errorf("Volume = %f, want %f", c.Volume, wantVol)
	}
}

func TestCandle_OHLC_TableDriven(t *testing.T) {
	tests := []struct {
		name                         string
		prices                       []float64
		wantOpen, wantHigh, wantLow, wantClose float64
	}{
		{
			name:      "ascending",
			prices:    []float64{10, 20, 30, 40},
			wantOpen:  10, wantHigh: 40, wantLow: 10, wantClose: 40,
		},
		{
			name:      "descending",
			prices:    []float64{40, 30, 20, 10},
			wantOpen:  40, wantHigh: 40, wantLow: 10, wantClose: 10,
		},
		{
			name:      "v_shape",
			prices:    []float64{100, 80, 60, 90},
			wantOpen:  100, wantHigh: 100, wantLow: 60, wantClose: 90,
		},
		{
			name:      "single_price",
			prices:    []float64{42},
			wantOpen:  42, wantHigh: 42, wantLow: 42, wantClose: 42,
		},
		{
			name:      "spike_and_dip",
			prices:    []float64{50, 200, 10, 50},
			wantOpen:  50, wantHigh: 200, wantLow: 10, wantClose: 50,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now()
			c := NewCandle(BTCUSDT, now, now.Add(5*time.Second))
			for _, p := range tt.prices {
				c.Apply(Trade{Price: p, Quantity: 1})
			}
			if c.Open != tt.wantOpen {
				t.Errorf("Open = %f, want %f", c.Open, tt.wantOpen)
			}
			if c.High != tt.wantHigh {
				t.Errorf("High = %f, want %f", c.High, tt.wantHigh)
			}
			if c.Low != tt.wantLow {
				t.Errorf("Low = %f, want %f", c.Low, tt.wantLow)
			}
			if c.Close != tt.wantClose {
				t.Errorf("Close = %f, want %f", c.Close, tt.wantClose)
			}
		})
	}
}

func TestNewCandle_Fields(t *testing.T) {
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	closeTime := now.Add(5 * time.Second)
	c := NewCandle(SOLUSDT, now, closeTime)

	if c.Instrument != SOLUSDT {
		t.Errorf("Instrument = %v, want %v", c.Instrument, SOLUSDT)
	}
	if !c.OpenTime.Equal(now) {
		t.Errorf("OpenTime = %v, want %v", c.OpenTime, now)
	}
	if !c.CloseTime.Equal(closeTime) {
		t.Errorf("CloseTime = %v, want %v", c.CloseTime, closeTime)
	}
	if c.IsClosed {
		t.Error("new candle should not be closed")
	}
}
