package aggregator

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/mfarghaly/hi-candles/internal/domain"
	"github.com/mfarghaly/hi-candles/internal/exchange"
)

// Aggregator subscribes to multiple exchange connectors and merges their
// trade streams into a single consolidated output channel (fan-in pattern).
type Aggregator struct {
	connectors  []exchange.Connector
	instruments []domain.Instrument
	logger      *slog.Logger
}

// New creates an Aggregator that will fan-in trades from the given connectors.
func New(connectors []exchange.Connector, instruments []domain.Instrument, logger *slog.Logger) *Aggregator {
	return &Aggregator{
		connectors:  connectors,
		instruments: instruments,
		logger:      logger.With("component", "aggregator"),
	}
}

// Run subscribes to all connectors and returns a merged trade channel.
// The returned channel is closed when all connector channels have closed
// (i.e. ctx is cancelled or all connectors encounter unrecoverable errors).
func (a *Aggregator) Run(ctx context.Context) (<-chan domain.Trade, error) {
	sources := make([]<-chan domain.Trade, 0, len(a.connectors))

	for _, conn := range a.connectors {
		ch, err := conn.Subscribe(ctx, a.instruments)
		if err != nil {
			return nil, fmt.Errorf("subscribe to %s: %w", conn.Name(), err)
		}
		a.logger.Info("subscribed", "exchange", conn.Name())
		sources = append(sources, ch)
	}

	out := merge(ctx, sources)
	return out, nil
}

// merge fans-in multiple read-only trade channels into a single channel.
// The output channel is closed when all input channels are closed.
func merge(ctx context.Context, sources []<-chan domain.Trade) <-chan domain.Trade {
	out := make(chan domain.Trade, 256)

	var wg sync.WaitGroup
	wg.Add(len(sources))

	for _, ch := range sources {
		go func(src <-chan domain.Trade) {
			defer wg.Done()
			for {
				select {
				case trade, ok := <-src:
					if !ok {
						return
					}
					select {
					case out <- trade:
					case <-ctx.Done():
						return
					}
				case <-ctx.Done():
					return
				}
			}
		}(ch)
	}

	go func() {
		wg.Wait()
		close(out)
	}()

	return out
}
