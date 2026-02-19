package okx

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mfarghaly/hi-candles/internal/domain"
)

const (
	wsURL = "wss://ws.okx.com:8443/ws/v5/public"

	maxReconnectDelay = 30 * time.Second
	initReconnectWait = 1 * time.Second
	// OKX server sends pings every 20s and drops after 60s without pong.
	readTimeout = 60 * time.Second
)

// Connector implements exchange.Connector for OKX spot trades.
type Connector struct {
	logger *slog.Logger
}

// New creates a new OKX connector.
func New(logger *slog.Logger) *Connector {
	return &Connector{logger: logger.With("exchange", "okx")}
}

func (c *Connector) Name() string { return "okx" }

// Subscribe connects to OKX public trade streams and emits normalised trades.
// It reconnects automatically on transient failures.
func (c *Connector) Subscribe(ctx context.Context, instruments []domain.Instrument) (<-chan domain.Trade, error) {
	if len(instruments) == 0 {
		return nil, fmt.Errorf("okx: no instruments provided")
	}

	args := buildArgs(instruments)
	out := make(chan domain.Trade, 256)

	go c.readLoop(ctx, args, out)

	return out, nil
}

func (c *Connector) readLoop(ctx context.Context, args []channelArg, out chan<- domain.Trade) {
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

func (c *Connector) connect(ctx context.Context, args []channelArg) (*websocket.Conn, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return nil, fmt.Errorf("okx dial: %w", err)
	}

	sub := subscribeMsg{Op: "subscribe", Args: args}
	if err := conn.WriteJSON(sub); err != nil {
		conn.Close()
		return nil, fmt.Errorf("okx subscribe: %w", err)
	}

	// OKX server sends WebSocket-level pings every 20s.
	// gorilla/websocket auto-replies with pong. We just refresh the read
	// deadline on each ping to avoid false timeouts.
	conn.SetReadDeadline(time.Now().Add(readTimeout))
	conn.SetPingHandler(func(appData string) error {
		conn.SetReadDeadline(time.Now().Add(readTimeout))
		return conn.WriteControl(
			websocket.PongMessage, []byte(appData),
			time.Now().Add(5*time.Second),
		)
	})

	c.logger.Info("connected and subscribed", "instruments", len(args))
	return conn, nil
}

func (c *Connector) consumeMessages(ctx context.Context, conn *websocket.Conn, out chan<- domain.Trade) {
	// Context cancellation goroutine — needed because ReadMessage blocks.
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-done:
		case <-ctx.Done():
			conn.Close()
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

		trades, err := parseMessage(msg)
		if err != nil {
			// Non-trade messages (subscribe ack, event notices) are expected.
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

type channelArg struct {
	Channel string `json:"channel"`
	InstID  string `json:"instId"`
}

type subscribeMsg struct {
	Op   string       `json:"op"`
	Args []channelArg `json:"args"`
}

// buildArgs creates OKX subscription arguments for the given instruments.
// OKX spot symbols use the canonical format with hyphen: "BTC-USDT".
func buildArgs(instruments []domain.Instrument) []channelArg {
	args := make([]channelArg, len(instruments))
	for i, inst := range instruments {
		args[i] = channelArg{Channel: "trades", InstID: string(inst)}
	}
	return args
}

type wsMsg struct {
	Arg  *msgArg         `json:"arg"`
	Data json.RawMessage `json:"data"`
	// Fields present on non-data messages (subscribe ack, errors).
	Event string `json:"event"`
}

type msgArg struct {
	Channel string `json:"channel"`
	InstID  string `json:"instId"`
}

type tradeEntry struct {
	InstID  string `json:"instId"`
	Price   string `json:"px"`
	Size    string `json:"sz"`
	Side    string `json:"side"`
	TradeTS string `json:"ts"`
}

// parseMessage parses an OKX WebSocket message and returns zero or more
// normalised trades. Returns an error for non-trade messages which the
// caller silently ignores.
func parseMessage(raw []byte) ([]domain.Trade, error) {
	var envelope wsMsg
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, fmt.Errorf("unmarshal envelope: %w", err)
	}

	// Skip non-data messages (subscribe ack, errors, notices).
	if envelope.Arg == nil || envelope.Data == nil {
		return nil, fmt.Errorf("non-trade message: event=%s", envelope.Event)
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
	inst, err := domain.ParseInstrument(e.InstID)
	if err != nil {
		return domain.Trade{}, err
	}

	price, err := strconv.ParseFloat(e.Price, 64)
	if err != nil {
		return domain.Trade{}, fmt.Errorf("parse price %q: %w", e.Price, err)
	}

	qty, err := strconv.ParseFloat(e.Size, 64)
	if err != nil {
		return domain.Trade{}, fmt.Errorf("parse size %q: %w", e.Size, err)
	}

	tsMs, err := strconv.ParseInt(e.TradeTS, 10, 64)
	if err != nil {
		return domain.Trade{}, fmt.Errorf("parse timestamp %q: %w", e.TradeTS, err)
	}

	return domain.Trade{
		Instrument: inst,
		Price:      price,
		Quantity:   qty,
		Timestamp:  time.UnixMilli(tsMs),
		Exchange:   "okx",
	}, nil
}
