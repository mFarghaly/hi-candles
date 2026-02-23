package aggregator

import (
	"context"
	"fmt"
	"testing"

	"github.com/mfarghaly/hi-candles/internal/domain"
)

func BenchmarkMerge(b *testing.B) {
	trade := domain.Trade{
		Instrument: domain.BTCUSDT,
		Price:      42000.50,
		Quantity:   0.123,
		Exchange:   "bench",
	}

	for _, numSources := range []int{3, 10} {
		b.Run(fmt.Sprintf("sources_%d", numSources), func(b *testing.B) {
			for b.Loop() {
				sources := make([]<-chan domain.Trade, numSources)
				for i := range numSources {
					ch := make(chan domain.Trade, 100)
					for range 100 {
						ch <- trade
					}
					close(ch)
					sources[i] = ch
				}

				out := merge(context.Background(), sources)
				for range out {
				}
			}
		})
	}
}
