package server

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

func newTestManager() *SubscriptionManager {
	return NewSubscriptionManager(slog.Default())
}

func recv(t *testing.T, ch <-chan domain.Candle) domain.Candle {
	t.Helper()
	select {
	case c, ok := <-ch:
		if !ok {
			t.Fatal("channel closed unexpectedly")
		}
		return c
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for candle")
		return domain.Candle{}
	}
}

func assertEmpty(t *testing.T, ch <-chan domain.Candle) {
	t.Helper()
	select {
	case c := <-ch:
		t.Fatalf("expected no candle, got %+v", c)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestSubscribe_ReceivesMatchingCandles(t *testing.T) {
	m := newTestManager()
	ctx := context.Background()

	ch, cancel := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT})
	defer cancel()

	m.Broadcast(domain.Candle{Instrument: domain.BTCUSDT, Open: 100})

	c := recv(t, ch)
	if c.Instrument != domain.BTCUSDT {
		t.Errorf("Instrument = %v, want BTC-USDT", c.Instrument)
	}
	if c.Open != 100 {
		t.Errorf("Open = %f, want 100", c.Open)
	}
}

func TestSubscribe_FiltersUnwantedInstruments(t *testing.T) {
	m := newTestManager()
	ctx := context.Background()

	ch, cancel := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT})
	defer cancel()

	m.Broadcast(domain.Candle{Instrument: domain.ETHUSDT, Open: 50})

	assertEmpty(t, ch)
}

func TestSubscribe_MultipleInstruments(t *testing.T) {
	m := newTestManager()
	ctx := context.Background()

	ch, cancel := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT, domain.ETHUSDT})
	defer cancel()

	m.Broadcast(domain.Candle{Instrument: domain.BTCUSDT, Open: 100})
	m.Broadcast(domain.Candle{Instrument: domain.ETHUSDT, Open: 50})
	m.Broadcast(domain.Candle{Instrument: domain.SOLUSDT, Open: 10})

	c1 := recv(t, ch)
	c2 := recv(t, ch)

	instruments := map[domain.Instrument]bool{c1.Instrument: true, c2.Instrument: true}
	if !instruments[domain.BTCUSDT] || !instruments[domain.ETHUSDT] {
		t.Errorf("expected BTC-USDT and ETH-USDT, got %v and %v", c1.Instrument, c2.Instrument)
	}

	assertEmpty(t, ch) // SOL-USDT should be filtered
}

func TestSubscribe_MultipleSubscribers(t *testing.T) {
	m := newTestManager()
	ctx := context.Background()

	ch1, cancel1 := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT})
	defer cancel1()

	ch2, cancel2 := m.Subscribe(ctx, []domain.Instrument{domain.ETHUSDT})
	defer cancel2()

	ch3, cancel3 := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT, domain.ETHUSDT})
	defer cancel3()

	m.Broadcast(domain.Candle{Instrument: domain.BTCUSDT, Open: 100})

	recv(t, ch1)        // should receive BTC
	assertEmpty(t, ch2) // ETH-only subscriber should not receive BTC
	recv(t, ch3)        // BTC+ETH subscriber should receive BTC

	m.Broadcast(domain.Candle{Instrument: domain.ETHUSDT, Open: 50})

	assertEmpty(t, ch1) // BTC-only subscriber should not receive ETH
	recv(t, ch2)        // should receive ETH
	recv(t, ch3)        // should receive ETH
}

func TestUnsubscribe_ClosesChannel(t *testing.T) {
	m := newTestManager()
	ctx := context.Background()

	ch, cancel := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT})

	if m.Count() != 1 {
		t.Fatalf("Count() = %d, want 1", m.Count())
	}

	cancel()

	// Give the cleanup goroutine time to run.
	time.Sleep(50 * time.Millisecond)

	if m.Count() != 0 {
		t.Fatalf("Count() = %d after cancel, want 0", m.Count())
	}

	// Channel should be closed.
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected channel to be closed")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for channel close")
	}
}

func TestUnsubscribe_ContextCancel(t *testing.T) {
	m := newTestManager()
	ctx, ctxCancel := context.WithCancel(context.Background())

	ch, _ := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT})

	ctxCancel()

	time.Sleep(50 * time.Millisecond)

	if m.Count() != 0 {
		t.Fatalf("Count() = %d after context cancel, want 0", m.Count())
	}

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected channel to be closed")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out")
	}
}

func TestBroadcast_DropsForSlowSubscriber(t *testing.T) {
	m := newTestManager()
	ctx := context.Background()

	ch, cancel := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT})
	defer cancel()

	// Fill the subscriber's buffer (capacity=64).
	for i := range 64 {
		m.Broadcast(domain.Candle{Instrument: domain.BTCUSDT, Open: float64(i)})
	}

	// This one should be dropped without blocking.
	m.Broadcast(domain.Candle{Instrument: domain.BTCUSDT, Open: 999})

	// Drain and verify the 65th candle (999) was dropped.
	var prices []float64
	for range 64 {
		c := recv(t, ch)
		prices = append(prices, c.Open)
	}

	for _, p := range prices {
		if p == 999 {
			t.Error("dropped candle should not appear in output")
		}
	}
}

func TestRun_BroadcastsUntilChannelCloses(t *testing.T) {
	m := newTestManager()
	ctx := context.Background()

	ch, cancel := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT})
	defer cancel()

	candles := make(chan domain.Candle, 5)
	candles <- domain.Candle{Instrument: domain.BTCUSDT, Open: 1}
	candles <- domain.Candle{Instrument: domain.BTCUSDT, Open: 2}
	close(candles)

	// Run exits when candles channel closes.
	done := make(chan struct{})
	go func() {
		m.Run(ctx, candles)
		close(done)
	}()

	recv(t, ch)
	recv(t, ch)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not exit after candles channel closed")
	}
}

func TestCount(t *testing.T) {
	m := newTestManager()
	ctx := context.Background()

	if m.Count() != 0 {
		t.Fatalf("initial Count() = %d, want 0", m.Count())
	}

	_, cancel1 := m.Subscribe(ctx, []domain.Instrument{domain.BTCUSDT})
	_, cancel2 := m.Subscribe(ctx, []domain.Instrument{domain.ETHUSDT})

	if m.Count() != 2 {
		t.Fatalf("Count() = %d, want 2", m.Count())
	}

	cancel1()
	time.Sleep(50 * time.Millisecond)

	if m.Count() != 1 {
		t.Fatalf("Count() = %d after one cancel, want 1", m.Count())
	}

	cancel2()
	time.Sleep(50 * time.Millisecond)

	if m.Count() != 0 {
		t.Fatalf("Count() = %d after all cancel, want 0", m.Count())
	}
}
