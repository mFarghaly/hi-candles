package aggregator

import (
	"context"
	"log/slog"
	"sort"
	"testing"
	"time"

	"github.com/mfarghaly/hi-candles/internal/domain"
	"github.com/mfarghaly/hi-candles/internal/exchange"
)

// mockConnector is a test double that delivers pre-loaded trades.
type mockConnector struct {
	name   string
	trades []domain.Trade
}

func (m *mockConnector) Name() string { return m.name }

func (m *mockConnector) Subscribe(_ context.Context, _ []domain.Instrument) (<-chan domain.Trade, error) {
	ch := make(chan domain.Trade, len(m.trades))
	for _, t := range m.trades {
		ch <- t
	}
	close(ch)
	return ch, nil
}

// Compile-time check that mockConnector satisfies exchange.Connector.
var _ exchange.Connector = (*mockConnector)(nil)

func TestMerge_MultipleSourcesAreCombined(t *testing.T) {
	ch1 := make(chan domain.Trade, 2)
	ch2 := make(chan domain.Trade, 2)
	ch3 := make(chan domain.Trade, 2)

	ch1 <- domain.Trade{Exchange: "a", Price: 1}
	ch1 <- domain.Trade{Exchange: "a", Price: 2}
	close(ch1)

	ch2 <- domain.Trade{Exchange: "b", Price: 3}
	close(ch2)

	ch3 <- domain.Trade{Exchange: "c", Price: 4}
	ch3 <- domain.Trade{Exchange: "c", Price: 5}
	close(ch3)

	ctx := context.Background()
	out := merge(ctx, []<-chan domain.Trade{ch1, ch2, ch3})

	var got []float64
	for trade := range out {
		got = append(got, trade.Price)
	}

	sort.Float64s(got)
	want := []float64{1, 2, 3, 4, 5}
	if len(got) != len(want) {
		t.Fatalf("got %d trades, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("got[%d] = %f, want %f", i, got[i], want[i])
		}
	}
}

func TestMerge_ClosesWhenAllSourcesClosed(t *testing.T) {
	ch := make(chan domain.Trade)
	close(ch)

	ctx := context.Background()
	out := merge(ctx, []<-chan domain.Trade{ch})

	select {
	case _, ok := <-out:
		if ok {
			t.Fatal("expected channel to be closed")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for channel close")
	}
}

func TestMerge_StopsOnContextCancel(t *testing.T) {
	// A channel that never closes — simulates a live exchange feed.
	ch := make(chan domain.Trade)

	ctx, cancel := context.WithCancel(context.Background())
	out := merge(ctx, []<-chan domain.Trade{ch})

	cancel()

	select {
	case _, ok := <-out:
		if ok {
			t.Fatal("expected channel to be closed after cancel")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for channel close after cancel")
	}
}

func TestAggregator_Run(t *testing.T) {
	now := time.Now()

	connectors := []exchange.Connector{
		&mockConnector{
			name: "exchange_a",
			trades: []domain.Trade{
				{Instrument: domain.BTCUSDT, Price: 100, Exchange: "exchange_a", Timestamp: now},
				{Instrument: domain.ETHUSDT, Price: 200, Exchange: "exchange_a", Timestamp: now},
			},
		},
		&mockConnector{
			name: "exchange_b",
			trades: []domain.Trade{
				{Instrument: domain.BTCUSDT, Price: 101, Exchange: "exchange_b", Timestamp: now},
			},
		},
		&mockConnector{
			name: "exchange_c",
			trades: []domain.Trade{
				{Instrument: domain.SOLUSDT, Price: 50, Exchange: "exchange_c", Timestamp: now},
			},
		},
	}

	agg := New(connectors, domain.SupportedInstruments(), slog.Default())
	ctx := context.Background()

	out, err := agg.Run(ctx)
	if err != nil {
		t.Fatalf("Run() error: %v", err)
	}

	var got []domain.Trade
	for trade := range out {
		got = append(got, trade)
	}

	if len(got) != 4 {
		t.Fatalf("got %d trades, want 4", len(got))
	}

	exchanges := map[string]int{}
	for _, trade := range got {
		exchanges[trade.Exchange]++
	}
	if exchanges["exchange_a"] != 2 {
		t.Errorf("exchange_a trades = %d, want 2", exchanges["exchange_a"])
	}
	if exchanges["exchange_b"] != 1 {
		t.Errorf("exchange_b trades = %d, want 1", exchanges["exchange_b"])
	}
	if exchanges["exchange_c"] != 1 {
		t.Errorf("exchange_c trades = %d, want 1", exchanges["exchange_c"])
	}
}
