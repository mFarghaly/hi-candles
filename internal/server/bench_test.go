package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

func BenchmarkBroadcast(b *testing.B) {
	candle := domain.Candle{
		Instrument: domain.BTCUSDT,
		Open:       42000.0,
		High:       42100.0,
		Low:        41900.0,
		Close:      42050.0,
		Volume:     12.5,
		OpenTime:   time.Now(),
		CloseTime:  time.Now().Add(5 * time.Second),
	}

	for _, n := range []int{1, 10, 100, 1000} {
		b.Run(fmt.Sprintf("subscribers_%d", n), func(b *testing.B) {
			m := NewSubscriptionManager(discardLogger)
			ctx := context.Background()

			cancels := make([]context.CancelFunc, n)
			channels := make([]<-chan domain.Candle, n)
			for i := range n {
				ch, cancel := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT})
				channels[i] = ch
				cancels[i] = cancel
			}

			b.ResetTimer()
			for b.Loop() {
				m.Broadcast(candle)
				for _, ch := range channels {
					<-ch
				}
			}
			b.StopTimer()

			for _, cancel := range cancels {
				cancel()
			}
		})
	}
}

func BenchmarkBroadcast_Filtered(b *testing.B) {
	candle := domain.Candle{
		Instrument: domain.BTCUSDT,
		Open:       42000.0,
		High:       42100.0,
		Low:        41900.0,
		Close:      42050.0,
		Volume:     12.5,
	}

	m := NewSubscriptionManager(discardLogger)
	ctx := context.Background()

	chBTC, cancelBTC := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT})
	_, cancelETH := m.Subscribe(ctx, []domain.Instrument{domain.ETHUSDT})
	_, cancelSOL := m.Subscribe(ctx, []domain.Instrument{domain.SOLUSDT})
	defer cancelBTC()
	defer cancelETH()
	defer cancelSOL()

	b.ResetTimer()
	for b.Loop() {
		m.Broadcast(candle)
		<-chBTC
	}
}

func BenchmarkCandleToProto(b *testing.B) {
	now := time.Now()
	c := domain.Candle{
		Instrument: domain.BTCUSDT,
		Open:       42000.50,
		High:       42100.00,
		Low:        41900.25,
		Close:      42050.75,
		Volume:     12.345678,
		OpenTime:   now,
		CloseTime:  now.Add(5 * time.Second),
		IsClosed:   true,
	}

	b.ResetTimer()
	for b.Loop() {
		candleToProto(c)
	}
}
