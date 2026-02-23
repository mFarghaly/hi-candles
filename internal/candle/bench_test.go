package candle

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

func BenchmarkBuilder(b *testing.B) {
	instruments := []domain.Instrument{domain.BTCUSDT, domain.ETHUSDT, domain.SOLUSDT}

	b.Run("single_instrument", func(b *testing.B) {
		benchBuilder(b, instruments[:1], 1000)
	})
	b.Run("three_instruments", func(b *testing.B) {
		benchBuilder(b, instruments, 1000)
	})
}

func benchBuilder(b *testing.B, instruments []domain.Instrument, tradesPerInterval int) {
	b.Helper()

	trades := make([]domain.Trade, 0, tradesPerInterval*len(instruments))
	for i := range tradesPerInterval {
		for _, inst := range instruments {
			trades = append(trades, domain.Trade{
				Instrument: inst,
				Price:      42000.0 + float64(i%100),
				Quantity:   0.1,
			})
		}
	}

	builder := New(5*time.Second, discardLogger)

	b.ResetTimer()
	for b.Loop() {
		ctx, cancel := context.WithCancel(context.Background())
		tradeCh := make(chan domain.Trade, len(trades))
		tick := make(chan time.Time, 1)

		out := builder.Run(ctx, tradeCh, tick)

		for _, t := range trades {
			tradeCh <- t
		}

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range out {
			}
		}()

		tick <- time.Now()
		cancel()
		wg.Wait()
	}
}
