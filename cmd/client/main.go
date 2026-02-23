package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	candlesv1 "github.com/mfarghaly/hi-candles/gen/candles/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	var (
		serverAddr    string
		instruments   string
		tlsCA         string
		tlsSkipVerify bool
	)
	flag.StringVar(&serverAddr, "server", "localhost:50051", "candles gRPC server address")
	flag.StringVar(&instruments, "instruments", "BTC-USDT,ETH-USDT,SOL-USDT", "comma-separated instrument list")
	flag.StringVar(&tlsCA, "tls-ca", "", "path to CA certificate for server verification (enables TLS)")
	flag.BoolVar(&tlsSkipVerify, "tls-skip-verify", false, "skip TLS certificate verification (for development only)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(logger, serverAddr, instruments, tlsCA, tlsSkipVerify); err != nil {
		logger.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger, serverAddr, instruments, tlsCA string, tlsSkipVerify bool) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	instList := parseInstruments(instruments)
	if len(instList) == 0 {
		return fmt.Errorf("no instruments provided")
	}

	logger.Info("connecting to candles server",
		"server", serverAddr,
		"instruments", instList,
	)

	transportCreds, err := buildTransportCredentials(logger, tlsCA, tlsSkipVerify)
	if err != nil {
		return err
	}

	conn, err := grpc.NewClient(serverAddr,
		grpc.WithTransportCredentials(transportCreds),
	)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	client := candlesv1.NewCandleServiceClient(conn)

	stream, err := client.Subscribe(ctx, &candlesv1.SubscribeRequest{
		Instruments: instList,
	})
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	logger.Info("subscribed, waiting for candles...")

	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			logger.Info("stream closed by server")
			return nil
		}
		if err != nil {
			if ctx.Err() != nil {
				logger.Info("interrupted")
				return nil
			}
			return fmt.Errorf("recv: %w", err)
		}

		printCandle(resp)
	}
}

func parseInstruments(raw string) []string {
	var out []string
	for _, s := range strings.Split(raw, ",") {
		s = strings.TrimSpace(s)
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func printCandle(c *candlesv1.SubscribeResponse) {
	status := "PARTIAL"
	if c.IsClosed {
		status = "CLOSED "
	}

	fmt.Printf("[%s] %-8s  O=%-12.4f H=%-12.4f L=%-12.4f C=%-12.4f V=%-12.6f\n",
		status,
		c.Instrument,
		c.Open,
		c.High,
		c.Low,
		c.Close,
		c.Volume,
	)
}

func buildTransportCredentials(logger *slog.Logger, caFile string, skipVerify bool) (credentials.TransportCredentials, error) {
	if caFile == "" && !skipVerify {
		logger.Warn("TLS disabled, using insecure connection")
		return insecure.NewCredentials(), nil
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	if skipVerify {
		logger.Warn("TLS certificate verification disabled")
		tlsCfg.InsecureSkipVerify = true
	}

	if caFile != "" {
		caPEM, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read CA certificate: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("failed to parse CA certificate %q", caFile)
		}
		tlsCfg.RootCAs = pool
		logger.Info("TLS enabled", "ca", caFile)
	}

	return credentials.NewTLS(tlsCfg), nil
}
