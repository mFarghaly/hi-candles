package binance

import "testing"

var benchMsg = []byte(`{"stream":"btcusdt@trade","data":{"e":"trade","E":1672515782136,"s":"BTCUSDT","t":12345,"p":"42000.50","q":"0.123","T":1672515782136,"m":true,"M":true}}`)

func BenchmarkParseCombinedMessage(b *testing.B) {
	for b.Loop() {
		parseCombinedMessage(benchMsg)
	}
}
