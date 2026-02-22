package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mfarghaly/hi-candles/internal/aggregator"
	"github.com/mfarghaly/hi-candles/internal/candle"
	"github.com/mfarghaly/hi-candles/internal/domain"
	"github.com/mfarghaly/hi-candles/internal/exchange"
	"github.com/mfarghaly/hi-candles/internal/exchange/binance"
	"github.com/mfarghaly/hi-candles/internal/exchange/bybit"
	"github.com/mfarghaly/hi-candles/internal/exchange/okx"
	"github.com/mfarghaly/hi-candles/internal/server"
	"google.golang.org/grpc"
)

func main() {
	var (
		port     int
		interval int
	)
	flag.IntVar(&port, "port", 50051, "gRPC server port")
	flag.IntVar(&interval, "interval", 5, "candle interval in seconds")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(logger, port, time.Duration(interval)*time.Second); err != nil {
		logger.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger, port int, interval time.Duration) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	instruments := domain.SupportedInstruments()
	logger.Info("starting candles server",
		"port", port,
		"interval", interval,
		"instruments", instruments,
	)

	connectors := []exchange.Connector{
		binance.New(logger),
		bybit.New(logger),
		okx.New(logger),
	}

	agg := aggregator.New(connectors, instruments, logger)
	trades, err := agg.Run(ctx)
	if err != nil {
		return fmt.Errorf("aggregator: %w", err)
	}

	builder := candle.New(interval, logger)
	candles := builder.Run(ctx, trades, nil)

	subMgr := server.NewSubscriptionManager(logger)
	go subMgr.Run(ctx, candles)

	grpcServer := grpc.NewServer()
	svc := server.NewGRPCServer(subMgr, logger)
	svc.Register(grpcServer)

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	// Serve in a goroutine so we can wait for shutdown signal.
	errCh := make(chan error, 1)
	go func() {
		logger.Info("gRPC server listening", "addr", lis.Addr().String())
		errCh <- grpcServer.Serve(lis)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received, stopping gracefully...")
		grpcServer.GracefulStop()
		return nil
	case err := <-errCh:
		return fmt.Errorf("grpc serve: %w", err)
	}
}
