package okx

import "testing"

var benchMsg = []byte(`{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","tradeId":"130639474","px":"42219.9","sz":"0.12060306","side":"buy","ts":"1630048897897","count":"3"}]}`)

func BenchmarkParseMessage(b *testing.B) {
	for b.Loop() {
		parseMessage(benchMsg)
	}
}
