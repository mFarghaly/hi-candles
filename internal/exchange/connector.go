package exchange

import (
	"context"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

// Connector abstracts a real-time trade feed from a single exchange.
// Each implementation connects via WebSocket, normalises the exchange's
// native message format into domain.Trade values, and delivers them on
// a channel. Implementations must handle reconnection internally.
type Connector interface {
	// Subscribe opens a WebSocket connection and returns a channel that
	// receives normalised trades for the requested instruments.
	// The channel is closed when ctx is cancelled or an unrecoverable
	// error occurs. Transient failures should be retried transparently.
	Subscribe(ctx context.Context, instruments []domain.Instrument) (<-chan domain.Trade, error)

	// Name returns a human-readable identifier for the exchange (e.g. "binance").
	Name() string
}
