package main

import (
	"context"
	"crypto/tls"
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
	"google.golang.org/grpc/credentials"
)

func main() {
	var (
		port     int
		interval int
		tlsCert  string
		tlsKey   string
	)
	flag.IntVar(&port, "port", 50051, "gRPC server port")
	flag.IntVar(&interval, "interval", 5, "candle interval in seconds")
	flag.StringVar(&tlsCert, "tls-cert", "", "path to TLS certificate file (enables TLS when set with --tls-key)")
	flag.StringVar(&tlsKey, "tls-key", "", "path to TLS private key file (enables TLS when set with --tls-cert)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(logger, port, time.Duration(interval)*time.Second, tlsCert, tlsKey); err != nil {
		logger.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger, port int, interval time.Duration, tlsCert, tlsKey string) error {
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

	serverOpts, err := buildServerOpts(logger, tlsCert, tlsKey)
	if err != nil {
		return err
	}

	grpcServer := grpc.NewServer(serverOpts...)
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

func buildServerOpts(logger *slog.Logger, certFile, keyFile string) ([]grpc.ServerOption, error) {
	if certFile == "" && keyFile == "" {
		logger.Warn("TLS disabled, running insecure gRPC server")
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("both --tls-cert and --tls-key must be provided to enable TLS")
	}

	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load TLS key pair: %w", err)
	}

	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}

	logger.Info("TLS enabled", "cert", certFile)
	return []grpc.ServerOption{grpc.Creds(credentials.NewTLS(tlsCfg))}, nil
}
