package bybit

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
	wsURL = "wss://stream.bybit.com/v5/public/spot"

	maxReconnectDelay = 30 * time.Second
	initReconnectWait = 1 * time.Second
	pingInterval      = 20 * time.Second
	readTimeout       = 60 * time.Second
)

// Connector implements exchange.Connector for Bybit spot trades.
type Connector struct {
	logger *slog.Logger
}

// New creates a new Bybit connector.
func New(logger *slog.Logger) *Connector {
	return &Connector{logger: logger.With("exchange", "bybit")}
}

func (c *Connector) Name() string { return "bybit" }

// Subscribe connects to Bybit public trade streams and emits normalised
// trades. It reconnects automatically on transient failures.
func (c *Connector) Subscribe(ctx context.Context, instruments []domain.Instrument) (<-chan domain.Trade, error) {
	if len(instruments) == 0 {
		return nil, fmt.Errorf("bybit: no instruments provided")
	}

	args := buildArgs(instruments)
	out := make(chan domain.Trade, 256)

	go c.readLoop(ctx, args, out)

	return out, nil
}

func (c *Connector) readLoop(ctx context.Context, args []string, out chan<- domain.Trade) {
	defer close(out)

	backoff := initReconnectWait

	for {
		if err := ctx.Err(); err != nil {
			return
		}

		conn, err := c.connect(ctx, args)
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

func (c *Connector) connect(ctx context.Context, args []string) (*websocket.Conn, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return nil, fmt.Errorf("bybit dial: %w", err)
	}

	sub := subscribeMsg{Op: "subscribe", Args: args}
	if err := conn.WriteJSON(sub); err != nil {
		conn.Close()
		return nil, fmt.Errorf("bybit subscribe: %w", err)
	}

	conn.SetReadDeadline(time.Now().Add(readTimeout))

	c.logger.Info("connected and subscribed", "args", args)
	return conn, nil
}

func (c *Connector) consumeMessages(ctx context.Context, conn *websocket.Conn, out chan<- domain.Trade) {
	pingTicker := time.NewTicker(pingInterval)
	defer pingTicker.Stop()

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
				// Bybit uses application-level pings.
				if err := conn.WriteJSON(map[string]string{"op": "ping"}); err != nil {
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

		conn.SetReadDeadline(time.Now().Add(readTimeout))

		trades, err := parseMessage(msg)
		if err != nil {
			// Non-trade messages (subscribe ack, pong) are expected.
			continue
		}

		for _, trade := range trades {
			select {
			case out <- trade:
			case <-ctx.Done():
				return
			}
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

type subscribeMsg struct {
	Op   string   `json:"op"`
	Args []string `json:"args"`
}

// buildArgs creates Bybit subscription topics for the given instruments.
// Bybit spot symbols are uppercase without separator: "BTCUSDT".
func buildArgs(instruments []domain.Instrument) []string {
	args := make([]string, len(instruments))
	for i, inst := range instruments {
		args[i] = "publicTrade." + toSymbol(inst)
	}
	return args
}

// toSymbol converts a canonical instrument (e.g. "BTC-USDT") to the Bybit
// spot format (e.g. "BTCUSDT").
func toSymbol(inst domain.Instrument) string {
	return strings.ReplaceAll(string(inst), "-", "")
}

// wsMsg is the top-level envelope for all Bybit WebSocket messages.
type wsMsg struct {
	Topic string          `json:"topic"`
	Type  string          `json:"type"`
	Data  json.RawMessage `json:"data"`
	Op    string          `json:"op"`
}

// tradeEntry is a single trade within the data array.
type tradeEntry struct {
	Symbol    string `json:"s"`
	Price     string `json:"p"`
	Quantity  string `json:"v"`
	Side      string `json:"S"`
	TradeTime int64  `json:"T"`
}

// parseMessage parses a Bybit WebSocket message and returns zero or more
// normalised trades. Returns an error for non-trade messages (pong, subscribe
// ack) which the caller silently ignores.
func parseMessage(raw []byte) ([]domain.Trade, error) {
	var envelope wsMsg
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, fmt.Errorf("unmarshal envelope: %w", err)
	}

	// Skip non-trade messages (subscribe response, pong, etc.)
	if envelope.Topic == "" || envelope.Data == nil {
		return nil, fmt.Errorf("non-trade message: op=%s", envelope.Op)
	}

	var entries []tradeEntry
	if err := json.Unmarshal(envelope.Data, &entries); err != nil {
		return nil, fmt.Errorf("unmarshal data: %w", err)
	}

	trades := make([]domain.Trade, 0, len(entries))
	for _, e := range entries {
		t, err := normalise(e)
		if err != nil {
			return nil, err
		}
		trades = append(trades, t)
	}
	return trades, nil
}

func normalise(e tradeEntry) (domain.Trade, error) {
	inst, err := domain.ParseInstrument(e.Symbol)
	if err != nil {
		return domain.Trade{}, err
	}

	price, err := strconv.ParseFloat(e.Price, 64)
	if err != nil {
		return domain.Trade{}, fmt.Errorf("parse price %q: %w", e.Price, err)
	}

	qty, err := strconv.ParseFloat(e.Quantity, 64)
	if err != nil {
		return domain.Trade{}, fmt.Errorf("parse quantity %q: %w", e.Quantity, err)
	}

	return domain.Trade{
		Instrument: inst,
		Price:      price,
		Quantity:   qty,
		Timestamp:  time.UnixMilli(e.TradeTime),
		Exchange:   "bybit",
	}, nil
}
