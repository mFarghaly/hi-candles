package server

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

// subscriber represents a single gRPC client subscription.
type subscriber struct {
	id          uint64
	instruments map[domain.Instrument]struct{}
	ch          chan domain.Candle
	cancel      context.CancelFunc
}

// wants reports whether this subscriber is interested in the given instrument.
func (s *subscriber) wants(inst domain.Instrument) bool {
	_, ok := s.instruments[inst]
	return ok
}

// SubscriptionManager broadcasts candles from the builder to all registered
// subscribers, filtering by each subscriber's instrument set. It is safe
// for concurrent use.
type SubscriptionManager struct {
	mu     sync.RWMutex
	subs   map[uint64]*subscriber
	nextID atomic.Uint64
	logger *slog.Logger
}

// NewSubscriptionManager creates a new manager.
func NewSubscriptionManager(logger *slog.Logger) *SubscriptionManager {
	return &SubscriptionManager{
		subs:   make(map[uint64]*subscriber),
		logger: logger.With("component", "subscription_manager"),
	}
}

// Subscribe registers a new subscriber for the given instruments and returns
// a channel that receives matching candle updates. Call the returned cancel
// function to unsubscribe and release resources.
func (m *SubscriptionManager) Subscribe(ctx context.Context, instruments []domain.Instrument) (<-chan domain.Candle, context.CancelFunc) {
	subCtx, cancel := context.WithCancel(ctx)

	filter := make(map[domain.Instrument]struct{}, len(instruments))
	for _, inst := range instruments {
		filter[inst] = struct{}{}
	}

	id := m.nextID.Add(1)
	sub := &subscriber{
		id:          id,
		instruments: filter,
		ch:          make(chan domain.Candle, 64),
		cancel:      cancel,
	}

	m.mu.Lock()
	m.subs[id] = sub
	m.mu.Unlock()

	m.logger.Info("subscriber added", "id", id, "instruments", instruments)

	// Auto-remove on context cancellation.
	go func() {
		<-subCtx.Done()
		m.remove(id)
	}()

	return sub.ch, cancel
}

// remove unregisters a subscriber and closes its channel.
func (m *SubscriptionManager) remove(id uint64) {
	m.mu.Lock()
	sub, ok := m.subs[id]
	if ok {
		delete(m.subs, id)
	}
	m.mu.Unlock()

	if ok {
		close(sub.ch)
		m.logger.Info("subscriber removed", "id", id)
	}
}

// Broadcast sends a candle to all subscribers whose filter matches the
// candle's instrument. Slow subscribers that can't keep up have their
// candle dropped (non-blocking send).
func (m *SubscriptionManager) Broadcast(c domain.Candle) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, sub := range m.subs {
		if !sub.wants(c.Instrument) {
			continue
		}
		select {
		case sub.ch <- c:
		default:
			m.logger.Warn("dropping candle for slow subscriber",
				"subscriber", sub.id,
				"instrument", c.Instrument,
			)
		}
	}
}

// Run reads candles from the builder output and broadcasts them until the
// candle channel is closed or the context is cancelled.
func (m *SubscriptionManager) Run(ctx context.Context, candles <-chan domain.Candle) {
	for {
		select {
		case <-ctx.Done():
			return
		case c, ok := <-candles:
			if !ok {
				return
			}
			m.Broadcast(c)
		}
	}
}

// Count returns the current number of active subscribers.
func (m *SubscriptionManager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.subs)
}
