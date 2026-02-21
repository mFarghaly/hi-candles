package candle

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

func newTestBuilder() *Builder {
	return New(5*time.Second, slog.Default())
}

// collectN reads n candles from ch with a timeout.
func collectN(t *testing.T, ch <-chan domain.Candle, n int) []domain.Candle {
	t.Helper()
	var out []domain.Candle
	for range n {
		select {
		case c, ok := <-ch:
			if !ok {
				t.Fatalf("channel closed after %d candles, wanted %d", len(out), n)
			}
			out = append(out, c)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out after %d candles, wanted %d", len(out), n)
		}
	}
	return out
}

func TestBuilder_PartialCandleOnEveryTrade(t *testing.T) {
	b := newTestBuilder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	trades := make(chan domain.Trade, 10)
	tick := make(chan time.Time)

	out := b.Run(ctx, trades, tick)

	trades <- domain.Trade{Instrument: domain.BTCUSDT, Price: 100, Quantity: 1}
	trades <- domain.Trade{Instrument: domain.BTCUSDT, Price: 105, Quantity: 2}
	trades <- domain.Trade{Instrument: domain.BTCUSDT, Price: 95, Quantity: 0.5}

	candles := collectN(t, out, 3)

	for _, c := range candles {
		if c.IsClosed {
			t.Error("partial candle should not be closed")
		}
		if c.Instrument != domain.BTCUSDT {
			t.Errorf("Instrument = %v, want BTC-USDT", c.Instrument)
		}
	}

	last := candles[2]
	if last.Open != 100 {
		t.Errorf("Open = %f, want 100", last.Open)
	}
	if last.High != 105 {
		t.Errorf("High = %f, want 105", last.High)
	}
	if last.Low != 95 {
		t.Errorf("Low = %f, want 95", last.Low)
	}
	if last.Close != 95 {
		t.Errorf("Close = %f, want 95", last.Close)
	}
	if last.Volume != 3.5 {
		t.Errorf("Volume = %f, want 3.5", last.Volume)
	}
}

func TestBuilder_ClosedCandleOnTick(t *testing.T) {
	b := newTestBuilder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	trades := make(chan domain.Trade, 10)
	tick := make(chan time.Time)

	out := b.Run(ctx, trades, tick)

	trades <- domain.Trade{Instrument: domain.BTCUSDT, Price: 100, Quantity: 1}
	collectN(t, out, 1) // drain partial

	// Fire tick to close the interval.
	tick <- time.Now()

	closed := collectN(t, out, 1)
	if !closed[0].IsClosed {
		t.Error("candle should be closed after tick")
	}
	if closed[0].Open != 100 {
		t.Errorf("Open = %f, want 100", closed[0].Open)
	}
}

func TestBuilder_MultipleInstruments(t *testing.T) {
	b := newTestBuilder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	trades := make(chan domain.Trade, 10)
	tick := make(chan time.Time)

	out := b.Run(ctx, trades, tick)

	trades <- domain.Trade{Instrument: domain.BTCUSDT, Price: 100, Quantity: 1}
	trades <- domain.Trade{Instrument: domain.ETHUSDT, Price: 50, Quantity: 2}
	trades <- domain.Trade{Instrument: domain.SOLUSDT, Price: 10, Quantity: 5}

	partials := collectN(t, out, 3)

	instruments := map[domain.Instrument]bool{}
	for _, c := range partials {
		instruments[c.Instrument] = true
	}
	if len(instruments) != 3 {
		t.Errorf("got %d instruments, want 3", len(instruments))
	}

	// Fire tick — should close all 3 instruments.
	tick <- time.Now()

	closedCandles := collectN(t, out, 3)
	for _, c := range closedCandles {
		if !c.IsClosed {
			t.Errorf("candle for %v should be closed", c.Instrument)
		}
	}
}

func TestBuilder_EmptyIntervalSkipped(t *testing.T) {
	b := newTestBuilder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	trades := make(chan domain.Trade, 10)
	tick := make(chan time.Time)

	out := b.Run(ctx, trades, tick)

	// Fire tick with no trades — nothing should be emitted.
	tick <- time.Now()

	// Now send a trade in the new interval.
	trades <- domain.Trade{Instrument: domain.BTCUSDT, Price: 200, Quantity: 1}

	c := collectN(t, out, 1)
	if c[0].IsClosed {
		t.Error("should be a partial candle")
	}
	if c[0].Open != 200 {
		t.Errorf("Open = %f, want 200 (new interval)", c[0].Open)
	}
}

func TestBuilder_NewCandleAfterTick(t *testing.T) {
	b := newTestBuilder()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	trades := make(chan domain.Trade, 10)
	tick := make(chan time.Time)

	out := b.Run(ctx, trades, tick)

	// First interval.
	trades <- domain.Trade{Instrument: domain.BTCUSDT, Price: 100, Quantity: 1}
	collectN(t, out, 1) // drain partial

	tick <- time.Now()
	collectN(t, out, 1) // drain closed

	// Second interval — new candle should start fresh.
	trades <- domain.Trade{Instrument: domain.BTCUSDT, Price: 200, Quantity: 3}

	c := collectN(t, out, 1)
	if c[0].Open != 200 {
		t.Errorf("Open = %f, want 200 (fresh candle)", c[0].Open)
	}
	if c[0].Volume != 3 {
		t.Errorf("Volume = %f, want 3 (fresh candle)", c[0].Volume)
	}
}

func TestBuilder_ClosesOnTradesChannelClose(t *testing.T) {
	b := newTestBuilder()
	ctx := context.Background()

	trades := make(chan domain.Trade, 10)
	tick := make(chan time.Time)

	out := b.Run(ctx, trades, tick)

	trades <- domain.Trade{Instrument: domain.BTCUSDT, Price: 100, Quantity: 1}
	collectN(t, out, 1) // drain partial

	close(trades)

	// Should get the closed candle then the channel should close.
	c := collectN(t, out, 1)
	if !c[0].IsClosed {
		t.Error("candle should be closed when trades channel closes")
	}

	// Output channel should be closed now.
	select {
	case _, ok := <-out:
		if ok {
			t.Error("output channel should be closed")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for output channel close")
	}
}

func TestBuilder_OHLC_TableDriven(t *testing.T) {
	tests := []struct {
		name                                   string
		trades                                 []domain.Trade
		wantOpen, wantHigh, wantLow, wantClose float64
		wantVolume                             float64
	}{
		{
			name: "ascending prices",
			trades: []domain.Trade{
				{Instrument: domain.BTCUSDT, Price: 10, Quantity: 1},
				{Instrument: domain.BTCUSDT, Price: 20, Quantity: 1},
				{Instrument: domain.BTCUSDT, Price: 30, Quantity: 1},
			},
			wantOpen: 10, wantHigh: 30, wantLow: 10, wantClose: 30, wantVolume: 3,
		},
		{
			name: "descending prices",
			trades: []domain.Trade{
				{Instrument: domain.BTCUSDT, Price: 30, Quantity: 2},
				{Instrument: domain.BTCUSDT, Price: 20, Quantity: 2},
				{Instrument: domain.BTCUSDT, Price: 10, Quantity: 2},
			},
			wantOpen: 30, wantHigh: 30, wantLow: 10, wantClose: 10, wantVolume: 6,
		},
		{
			name: "spike and dip",
			trades: []domain.Trade{
				{Instrument: domain.BTCUSDT, Price: 50, Quantity: 1},
				{Instrument: domain.BTCUSDT, Price: 200, Quantity: 1},
				{Instrument: domain.BTCUSDT, Price: 10, Quantity: 1},
				{Instrument: domain.BTCUSDT, Price: 80, Quantity: 1},
			},
			wantOpen: 50, wantHigh: 200, wantLow: 10, wantClose: 80, wantVolume: 4,
		},
		{
			name: "single trade",
			trades: []domain.Trade{
				{Instrument: domain.BTCUSDT, Price: 42, Quantity: 0.5},
			},
			wantOpen: 42, wantHigh: 42, wantLow: 42, wantClose: 42, wantVolume: 0.5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBuilder()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			trades := make(chan domain.Trade, len(tt.trades))
			tick := make(chan time.Time)

			out := b.Run(ctx, trades, tick)

			for _, tr := range tt.trades {
				trades <- tr
			}
			// Drain partials.
			collectN(t, out, len(tt.trades))

			// Tick to close.
			tick <- time.Now()
			closed := collectN(t, out, 1)

			c := closed[0]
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
			if c.Volume != tt.wantVolume {
				t.Errorf("Volume = %f, want %f", c.Volume, tt.wantVolume)
			}
			if !c.IsClosed {
				t.Error("candle should be closed")
			}
		})
	}
}
