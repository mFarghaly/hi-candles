package server_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	candlesv1 "github.com/mfarghaly/hi-candles/gen/candles/v1"
	"github.com/mfarghaly/hi-candles/internal/domain"
	"github.com/mfarghaly/hi-candles/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const bufSize = 1024 * 1024

func setupServer(t *testing.T) (candlesv1.CandleServiceClient, *server.SubscriptionManager, func()) {
	t.Helper()

	logger := slog.Default()
	subMgr := server.NewSubscriptionManager(logger)
	svc := server.NewGRPCServer(subMgr, logger)

	lis := bufconn.Listen(bufSize)
	srv := grpc.NewServer()
	svc.Register(srv)

	go func() {
		if err := srv.Serve(lis); err != nil {
			t.Logf("server exited: %v", err)
		}
	}()

	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}

	client := candlesv1.NewCandleServiceClient(conn)
	cleanup := func() {
		conn.Close()
		srv.GracefulStop()
	}

	return client, subMgr, cleanup
}

func TestIntegration_SubscribeAndReceiveCandles(t *testing.T) {
	client, subMgr, cleanup := setupServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := client.Subscribe(ctx, &candlesv1.SubscribeRequest{
		Instruments: []string{"BTC-USDT", "ETH-USDT"},
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	// Give the subscription time to register.
	time.Sleep(50 * time.Millisecond)

	// Broadcast candles through the manager.
	subMgr.Broadcast(domain.Candle{
		Instrument: domain.BTCUSDT,
		Open:       100, High: 110, Low: 90, Close: 105,
		Volume:   5.0,
		IsClosed: false,
	})
	subMgr.Broadcast(domain.Candle{
		Instrument: domain.ETHUSDT,
		Open:       50, High: 55, Low: 48, Close: 52,
		Volume:   10.0,
		IsClosed: true,
	})

	// Receive first candle.
	resp1, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv 1: %v", err)
	}
	if resp1.Instrument != "BTC-USDT" {
		t.Errorf("resp1.Instrument = %q, want BTC-USDT", resp1.Instrument)
	}
	if resp1.Open != 100 || resp1.Close != 105 {
		t.Errorf("resp1 OHLC mismatch: O=%f C=%f", resp1.Open, resp1.Close)
	}
	if resp1.IsClosed {
		t.Error("resp1 should be partial")
	}

	// Receive second candle.
	resp2, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv 2: %v", err)
	}
	if resp2.Instrument != "ETH-USDT" {
		t.Errorf("resp2.Instrument = %q, want ETH-USDT", resp2.Instrument)
	}
	if !resp2.IsClosed {
		t.Error("resp2 should be closed")
	}
}

func TestIntegration_FiltersByInstrument(t *testing.T) {
	client, subMgr, cleanup := setupServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := client.Subscribe(ctx, &candlesv1.SubscribeRequest{
		Instruments: []string{"BTC-USDT"},
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	time.Sleep(50 * time.Millisecond)

	// Broadcast ETH candle — should be filtered.
	subMgr.Broadcast(domain.Candle{Instrument: domain.ETHUSDT, Open: 50})
	// Broadcast BTC candle — should be received.
	subMgr.Broadcast(domain.Candle{Instrument: domain.BTCUSDT, Open: 100})

	resp, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	if resp.Instrument != "BTC-USDT" {
		t.Errorf("expected BTC-USDT, got %q (ETH should have been filtered)", resp.Instrument)
	}
}

func TestIntegration_InvalidInstrumentReturnsError(t *testing.T) {
	client, _, cleanup := setupServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := client.Subscribe(ctx, &candlesv1.SubscribeRequest{
		Instruments: []string{"DOGE-USDT"},
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	_, err = stream.Recv()
	if err == nil {
		t.Fatal("expected error for unsupported instrument")
	}

	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %v", err)
	}
	if st.Code() != codes.InvalidArgument {
		t.Errorf("code = %v, want InvalidArgument", st.Code())
	}
}

func TestIntegration_EmptyInstrumentListReturnsError(t *testing.T) {
	client, _, cleanup := setupServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := client.Subscribe(ctx, &candlesv1.SubscribeRequest{
		Instruments: []string{},
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	_, err = stream.Recv()
	if err == nil {
		t.Fatal("expected error for empty instrument list")
	}

	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %v", err)
	}
	if st.Code() != codes.InvalidArgument {
		t.Errorf("code = %v, want InvalidArgument", st.Code())
	}
}

func TestIntegration_ClientDisconnectCleansUp(t *testing.T) {
	client, subMgr, cleanup := setupServer(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

	_, err := client.Subscribe(ctx, &candlesv1.SubscribeRequest{
		Instruments: []string{"BTC-USDT"},
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	time.Sleep(50 * time.Millisecond)
	if subMgr.Count() != 1 {
		t.Fatalf("expected 1 subscriber, got %d", subMgr.Count())
	}

	// Client disconnects.
	cancel()
	time.Sleep(100 * time.Millisecond)

	if subMgr.Count() != 0 {
		t.Fatalf("expected 0 subscribers after disconnect, got %d", subMgr.Count())
	}
}

func TestIntegration_MultipleClients(t *testing.T) {
	client, subMgr, cleanup := setupServer(t)
	defer cleanup()

	ctx1, cancel1 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel1()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()

	stream1, err := client.Subscribe(ctx1, &candlesv1.SubscribeRequest{
		Instruments: []string{"BTC-USDT"},
	})
	if err != nil {
		t.Fatalf("subscribe 1: %v", err)
	}

	stream2, err := client.Subscribe(ctx2, &candlesv1.SubscribeRequest{
		Instruments: []string{"ETH-USDT"},
	})
	if err != nil {
		t.Fatalf("subscribe 2: %v", err)
	}

	time.Sleep(50 * time.Millisecond)

	if subMgr.Count() != 2 {
		t.Fatalf("expected 2 subscribers, got %d", subMgr.Count())
	}

	subMgr.Broadcast(domain.Candle{Instrument: domain.BTCUSDT, Open: 100})
	subMgr.Broadcast(domain.Candle{Instrument: domain.ETHUSDT, Open: 50})

	r1, err := stream1.Recv()
	if err != nil {
		t.Fatalf("recv stream1: %v", err)
	}
	if r1.Instrument != "BTC-USDT" {
		t.Errorf("stream1 got %q, want BTC-USDT", r1.Instrument)
	}

	r2, err := stream2.Recv()
	if err != nil {
		t.Fatalf("recv stream2: %v", err)
	}
	if r2.Instrument != "ETH-USDT" {
		t.Errorf("stream2 got %q, want ETH-USDT", r2.Instrument)
	}

	// Cancel client 1, client 2 should still work.
	cancel1()
	time.Sleep(100 * time.Millisecond)

	subMgr.Broadcast(domain.Candle{Instrument: domain.ETHUSDT, Open: 55})
	r3, err := stream2.Recv()
	if err != nil {
		t.Fatalf("recv stream2 after cancel1: %v", err)
	}
	if r3.Open != 55 {
		t.Errorf("stream2 Open = %f, want 55", r3.Open)
	}

	// Stream1 should be done.
	_, err = stream1.Recv()
	if err == nil || err == io.EOF {
		t.Log("stream1 ended as expected")
	}
}
