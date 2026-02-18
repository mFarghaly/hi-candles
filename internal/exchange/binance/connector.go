package binance

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mfarghaly/hi-candles/internal/domain"
)

const (
	baseWSURL = "wss://stream.binance.com:9443/stream?streams="

	maxReconnectDelay = 30 * time.Second
	initReconnectWait = 1 * time.Second
	pongWait          = 60 * time.Second
	pingInterval      = 20 * time.Second
)

// Connector implements exchange.Connector for Binance spot trades.
type Connector struct {
	logger *slog.Logger
}

// New creates a new Binance connector.
func New(logger *slog.Logger) *Connector {
	return &Connector{logger: logger.With("exchange", "binance")}
}

func (c *Connector) Name() string { return "binance" }

// Subscribe connects to Binance combined trade streams and emits normalised
// trades. It reconnects automatically on transient failures.
func (c *Connector) Subscribe(ctx context.Context, instruments []domain.Instrument) (<-chan domain.Trade, error) {
	if len(instruments) == 0 {
		return nil, fmt.Errorf("binance: no instruments provided")
	}

	url := buildURL(instruments)
	out := make(chan domain.Trade, 256)

	go c.readLoop(ctx, url, out)

	return out, nil
}

func (c *Connector) readLoop(ctx context.Context, url string, out chan<- domain.Trade) {
	defer close(out)

	backoff := initReconnectWait

	for {
		if err := ctx.Err(); err != nil {
			return
		}

		conn, err := c.connect(ctx, url)
		if err != nil {
			c.logger.Warn("connection failed, retrying", "err", err, "backoff", backoff)
			if !c.sleep(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, maxReconnectDelay)
			continue
		}

		backoff = initReconnectWait
		c.consumeMessages(ctx, conn, out)
		conn.Close()
	}
}

func (c *Connector) connect(ctx context.Context, url string) (*websocket.Conn, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	conn, _, err := dialer.DialContext(ctx, url, nil)
	if err != nil {
		return nil, fmt.Errorf("binance dial: %w", err)
	}

	conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	c.logger.Info("connected", "url", url)
	return conn, nil
}

func (c *Connector) consumeMessages(ctx context.Context, conn *websocket.Conn, out chan<- domain.Trade) {
	pingTicker := time.NewTicker(pingInterval)
	defer pingTicker.Stop()

	// Separate goroutine for pings since ReadMessage blocks.
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				conn.Close()
				return
			case <-pingTicker.C:
				if err := conn.WriteControl(
					websocket.PingMessage, nil,
					time.Now().Add(5*time.Second),
				); err != nil {
					c.logger.Warn("ping failed", "err", err)
					conn.Close()
					return
				}
			}
		}
	}()

	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() == nil {
				c.logger.Warn("read error, will reconnect", "err", err)
			}
			return
		}

		trade, err := parseCombinedMessage(msg)
		if err != nil {
			c.logger.Warn("parse error", "err", err, "raw", string(msg))
			continue
		}

		select {
		case out <- trade:
		case <-ctx.Done():
			return
		}
	}
}

// sleep returns false if context was cancelled during the wait.
func (c *Connector) sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// buildURL creates a Binance combined-stream URL for the given instruments.
// Binance spot symbols are lowercase with no separator: "btcusdt".
func buildURL(instruments []domain.Instrument) string {
	streams := make([]string, len(instruments))
	for i, inst := range instruments {
		sym := toSymbol(inst)
		streams[i] = sym + "@trade"
	}
	return baseWSURL + strings.Join(streams, "/")
}

// toSymbol converts a canonical instrument (e.g. "BTC-USDT") to the Binance
// spot format (e.g. "btcusdt").
func toSymbol(inst domain.Instrument) string {
	return strings.ToLower(strings.ReplaceAll(string(inst), "-", ""))
}

// combinedMsg is the wrapper Binance uses for combined streams.
type combinedMsg struct {
	Stream string          `json:"stream"`
	Data   json.RawMessage `json:"data"`
}

// tradeMsg is the raw trade payload from Binance.
type tradeMsg struct {
	Symbol    string `json:"s"`
	Price     string `json:"p"`
	Quantity  string `json:"q"`
	TradeTime int64  `json:"T"`
	IsMaker   bool   `json:"m"`
}

func parseCombinedMessage(raw []byte) (domain.Trade, error) {
	var wrapper combinedMsg
	if err := json.Unmarshal(raw, &wrapper); err != nil {
		return domain.Trade{}, fmt.Errorf("unmarshal wrapper: %w", err)
	}

	var msg tradeMsg
	if err := json.Unmarshal(wrapper.Data, &msg); err != nil {
		return domain.Trade{}, fmt.Errorf("unmarshal trade: %w", err)
	}

	inst, err := domain.ParseInstrument(msg.Symbol)
	if err != nil {
		return domain.Trade{}, err
	}

	price, err := strconv.ParseFloat(msg.Price, 64)
	if err != nil {
		return domain.Trade{}, fmt.Errorf("parse price %q: %w", msg.Price, err)
	}

	qty, err := strconv.ParseFloat(msg.Quantity, 64)
	if err != nil {
		return domain.Trade{}, fmt.Errorf("parse quantity %q: %w", msg.Quantity, err)
	}

	return domain.Trade{
		Instrument: inst,
		Price:      price,
		Quantity:   qty,
		Timestamp:  time.UnixMilli(msg.TradeTime),
		Exchange:   "binance",
	}, nil
}
