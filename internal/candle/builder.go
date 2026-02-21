package candle

import (
	"context"
	"log/slog"
	"time"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

// Builder consumes a merged trade stream and produces OHLC candles per
// instrument at a configurable interval. Partial candles (is_closed=false)
// are emitted on every trade; closed candles (is_closed=true) are emitted
// when the interval elapses.
type Builder struct {
	interval time.Duration
	logger   *slog.Logger
}

// New creates a Builder with the given candle interval.
func New(interval time.Duration, logger *slog.Logger) *Builder {
	return &Builder{
		interval: interval,
		logger:   logger.With("component", "candle_builder"),
	}
}

// Run reads trades from the input channel and emits candle updates to the
// returned channel. The output channel is closed when ctx is cancelled or
// the input channel is closed.
//
// For deterministic testing, pass a tick channel via WithTick. In production
// use nil and a real time.Ticker is created automatically.
func (b *Builder) Run(ctx context.Context, trades <-chan domain.Trade, tick <-chan time.Time) <-chan domain.Candle {
	out := make(chan domain.Candle, 256)

	var ticker *time.Ticker
	if tick == nil {
		ticker = time.NewTicker(b.interval)
		tick = ticker.C
	}

	go b.loop(ctx, trades, tick, ticker, out)

	return out
}

func (b *Builder) loop(
	ctx context.Context,
	trades <-chan domain.Trade,
	tick <-chan time.Time,
	ticker *time.Ticker,
	out chan<- domain.Candle,
) {
	defer close(out)
	if ticker != nil {
		defer ticker.Stop()
	}

	candles := make(map[domain.Instrument]*domain.Candle)
	intervalStart := time.Now().Truncate(b.interval)

	for {
		select {
		case <-ctx.Done():
			return

		case trade, ok := <-trades:
			if !ok {
				b.closeAll(candles, out)
				return
			}

			c, exists := candles[trade.Instrument]
			if !exists {
				c = domain.NewCandle(
					trade.Instrument,
					intervalStart,
					intervalStart.Add(b.interval),
				)
				candles[trade.Instrument] = c
			}

			c.Apply(trade)
			b.emit(ctx, *c, out)

		case now := <-tick:
			b.closeAll(candles, out)

			intervalStart = now.Truncate(b.interval)
			candles = make(map[domain.Instrument]*domain.Candle)
		}
	}
}

// emit sends a candle snapshot (partial) to the output channel.
func (b *Builder) emit(ctx context.Context, c domain.Candle, out chan<- domain.Candle) {
	select {
	case out <- c:
	case <-ctx.Done():
	}
}

// closeAll marks every active candle as closed and emits it. Empty candles
// (no trades during the interval) are skipped.
func (b *Builder) closeAll(candles map[domain.Instrument]*domain.Candle, out chan<- domain.Candle) {
	for _, c := range candles {
		if c.Empty() {
			continue
		}
		c.IsClosed = true
		select {
		case out <- *c:
		default:
		}
	}
}
