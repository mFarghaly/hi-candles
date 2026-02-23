package domain

import "testing"

func BenchmarkCandle_Apply(b *testing.B) {
	trade := Trade{Price: 42000.50, Quantity: 0.123}

	b.ResetTimer()
	for b.Loop() {
		c := Candle{}
		c.Apply(trade)
	}
}

func BenchmarkCandle_Apply_Sustained(b *testing.B) {
	trades := [4]Trade{
		{Price: 42000.00, Quantity: 0.1},
		{Price: 42100.50, Quantity: 0.5},
		{Price: 41900.25, Quantity: 0.3},
		{Price: 42050.75, Quantity: 0.2},
	}

	b.ResetTimer()
	for b.Loop() {
		c := Candle{}
		for i := range 1000 {
			c.Apply(trades[i%len(trades)])
		}
	}
}

func BenchmarkParseInstrument(b *testing.B) {
	benchmarks := []struct {
		name string
		raw  string
	}{
		{"canonical", "BTC-USDT"},
		{"compact_lower", "btcusdt"},
		{"compact_upper", "BTCUSDT"},
		{"with_whitespace", "  ETH-USDT  "},
	}
	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			for b.Loop() {
				ParseInstrument(bm.raw)
			}
		})
	}
}
