package bybit

import "testing"

var benchMsg = []byte(`{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1672304486868,"data":[{"T":1672304486865,"s":"BTCUSDT","S":"Buy","v":"0.001","p":"16578.50","L":"PlusTick","i":"abc","BT":false}]}`)

func BenchmarkParseMessage(b *testing.B) {
	for b.Loop() {
		parseMessage(benchMsg)
	}
}
