# hi-candles

Real-time OHLC candle aggregation service that connects to three major cryptocurrency exchanges (Binance, Bybit, OKX), normalises their trade streams, builds configurable-interval candles, and delivers them to clients over gRPC server-streaming.

## Architecture

```
┌──────────┐  ┌──────────┐  ┌──────────┐
│  Binance │  │  Bybit   │  │   OKX    │   Exchange WebSocket feeds
│  Adapter |  │  Adapter |  │  Adapter │
└────┬─────┘  └────┬─────┘  └────┬─────┘
     │             │             │
     └──────┬──────┴──────┬──────┘
            │  Aggregator │              Fan-in: merge all trade channels
            │  (fan-in)   │
            └──────┬──────┘
                   │
            ┌──────┴──────┐
            │   Candle    │              OHLC candle construction (N-second intervals)
            │   Builder   |
            └──────┬──────┘
                   │
          ┌────────┴────────┐
          │  Subscription   │            Per-client instrument filtering + fan-out
          │    Manager      │
          └────────┬────────┘
                   │
            ┌──────┴──────┐
            │ gRPC Server │              Server-streaming CandleService
            └──────┬──────┘
                   │
        ┌──────────┼──────────┐
        │          │          │
    ┌───┴───┐  ┌───┴───┐  ┌───┴───┐
    │Client │  │Client │  │Client │       Subscribe to specific instruments
    └───────┘  └───────┘  └───────┘
```

### Design Decisions

- **Domain-driven design** — core types (`Instrument`, `Trade`, `Candle`) live in `internal/domain/` with zero external dependencies, making the business logic trivially testable.
- **Connector interface** — each exchange implements `exchange.Connector`, allowing new exchanges to be added without modifying the aggregation pipeline.
- **Fan-in / fan-out** — the aggregator merges N trade channels into one; the subscription manager fans candles out to M clients with per-client instrument filtering.
- **Non-blocking broadcast** — slow clients have candles dropped rather than blocking the entire pipeline. This prevents one misbehaving consumer from affecting others.
- **Partial + closed candles** — clients receive real-time partial updates on every trade and a definitive closed candle when the interval elapses, enabling both live dashboards and historical storage.
- **Graceful shutdown** — `signal.NotifyContext` propagates `SIGINT`/`SIGTERM` through the entire goroutine tree via `context.Context`.
- **Optional TLS** — the gRPC server accepts `--tls-cert` and `--tls-key` flags for encrypted transport (TLS 1.2+), falling back to insecure mode when omitted.

## Project Structure

```
.
├── cmd/
│   ├── server/main.go          # Candles service entrypoint
│   └── client/main.go          # Client service entrypoint
├── proto/candles/v1/
│   └── candles.proto           # gRPC API contract
├── gen/candles/v1/             # Generated protobuf + gRPC Go code
├── internal/
│   ├── domain/                 # Core types: Instrument, Trade, Candle
│   ├── exchange/               # Connector interface
│   │   ├── binance/            # Binance WebSocket connector
│   │   ├── bybit/              # Bybit WebSocket connector
│   │   └── okx/                # OKX WebSocket connector
│   ├── aggregator/             # Fan-in trade merger
│   ├── candle/                 # OHLC candle builder
│   └── server/                 # gRPC server, subscription manager
├── Dockerfile.server
├── Dockerfile.client
├── docker-compose.yml
├── Makefile
├── buf.yaml
└── buf.gen.yaml
```

## Prerequisites

- **Go 1.25+**
- **Docker** and **Docker Compose** (for containerised deployment)
- **Buf** (optional, only needed to regenerate protobuf code: `go install github.com/bufbuild/buf/cmd/buf@latest`)

## Quick Start

### Docker Compose (recommended)

```bash
docker compose up --build
```

This starts both services:

- **candles-server** on port `50051` with a 5-second candle interval
- **candles-client** subscribing to `BTC-USDT`, `ETH-USDT`, `SOL-USDT` and printing candles to stdout

Stop with `Ctrl+C` or:

```bash
docker compose down
```

### Run Locally

```bash
# Build both binaries
make build

# Start the server (default: port 50051, 5s interval)
./bin/candles-server --port 50051 --interval 5

# In another terminal, start the client
./bin/candles-client --server localhost:50051 --instruments BTC-USDT,ETH-USDT,SOL-USDT
```

### CLI Flags

**Server (`candles-server`)**

| Flag         | Default | Description                                                  |
| ------------ | ------- | ------------------------------------------------------------ |
| `--port`     | `50051` | gRPC server listen port                                      |
| `--interval` | `5`     | Candle interval in seconds                                   |
| `--tls-cert` |         | Path to TLS certificate file (enables TLS with `--tls-key`)  |
| `--tls-key`  |         | Path to TLS private key file (enables TLS with `--tls-cert`) |

**Client (`candles-client`)**

| Flag                | Default                      | Description                                                  |
| ------------------- | ---------------------------- | ------------------------------------------------------------ |
| `--server`          | `localhost:50051`            | gRPC server address                                          |
| `--instruments`     | `BTC-USDT,ETH-USDT,SOL-USDT` | Comma-separated instrument list                              |
| `--tls-ca`          |                              | Path to CA certificate for server verification (enables TLS) |
| `--tls-skip-verify` | `false`                      | Skip TLS certificate verification (development only)         |

## Makefile Targets

| Target             | Description                                          |
| ------------------ | ---------------------------------------------------- |
| `make all`         | Lint, test, and build (default)                      |
| `make build`       | Build server and client binaries to `bin/`           |
| `make test`        | Run all tests with race detector                     |
| `make bench`       | Run all benchmarks (3 iterations, with memory stats) |
| `make lint`        | Run `go vet`                                         |
| `make proto`       | Lint and regenerate protobuf code via Buf            |
| `make docker-up`   | Build images and start via Docker Compose            |
| `make docker-down` | Stop Docker Compose services                         |
| `make clean`       | Remove built binaries                                |

## Testing

The project includes unit tests, integration tests, and benchmarks:

```bash
# Run all tests
make test

# Run with verbose output
go test ./... -v -count=1

# Run only integration tests (uses bufconn for in-process gRPC)
go test ./internal/server/ -v -run TestIntegration
```

### Test Coverage

| Package                         | What is tested                                                           |
| ------------------------------- | ------------------------------------------------------------------------ |
| `internal/domain`               | Instrument parsing/validation, Candle OHLC logic                         |
| `internal/exchange/binance`     | URL building, symbol conversion, message parsing                         |
| `internal/exchange/bybit`       | Subscription args, symbol conversion, message parsing                    |
| `internal/exchange/okx`         | Subscription args, message parsing, timestamp handling                   |
| `internal/aggregator`           | Fan-in merge, channel closure, context cancellation                      |
| `internal/candle`               | Partial/closed emission, multiple instruments, empty intervals           |
| `internal/server`               | Subscription filtering, fan-out, gRPC proto conversion                   |
| `internal/server` (integration) | End-to-end gRPC via bufconn: subscribe, filter, disconnect, multi-client |

### 🔥 Benchmarks

```bash
# Run all benchmarks
make bench

# Run a specific benchmark
go test ./internal/domain/ -bench=BenchmarkCandle_Apply -benchmem

# Compare before/after with benchstat
go test ./... -bench=. -benchmem -count=6 > old.txt
# ... make changes ...
go test ./... -bench=. -benchmem -count=6 > new.txt
benchstat old.txt new.txt
```

| Package                     | Benchmark                          | What is measured                                         |
| --------------------------- | ---------------------------------- | -------------------------------------------------------- |
| `internal/domain`           | `BenchmarkCandle_Apply`            | Single OHLC trade application                            |
| `internal/domain`           | `BenchmarkCandle_Apply_Sustained`  | 1000 consecutive trades into one candle                  |
| `internal/domain`           | `BenchmarkParseInstrument/*`       | Symbol normalisation across formats                      |
| `internal/exchange/binance` | `BenchmarkParseCombinedMessage`    | JSON decode + normalise for Binance combined stream      |
| `internal/exchange/bybit`   | `BenchmarkParseMessage`            | JSON decode + normalise for Bybit trade messages         |
| `internal/exchange/okx`     | `BenchmarkParseMessage`            | JSON decode + normalise for OKX trade messages           |
| `internal/aggregator`       | `BenchmarkMerge/sources_*`         | Fan-in throughput with 3 and 10 source channels          |
| `internal/candle`           | `BenchmarkBuilder/*`               | End-to-end trade → candle pipeline (1 and 3 instruments) |
| `internal/server`           | `BenchmarkBroadcast/subscribers_*` | Fan-out throughput at 1, 10, 100, and 1000 subscribers   |
| `internal/server`           | `BenchmarkBroadcast_Filtered`      | Broadcast with instrument filtering (3 subscribers)      |
| `internal/server`           | `BenchmarkCandleToProto`           | Domain candle → protobuf conversion                      |

## gRPC API

Defined in `proto/candles/v1/candles.proto`:

```protobuf
service CandleService {
  rpc Subscribe(SubscribeRequest) returns (stream SubscribeResponse);
}
```

**Request** — list of canonical instrument identifiers:

```json
{ "instruments": ["BTC-USDT", "ETH-USDT"] }
```

**Response stream** — OHLCV candle snapshots:

```json
{
  "instrument": "BTC-USDT",
  "open": 67432.5,
  "high": 67500.0,
  "low": 67400.1,
  "close": 67489.3,
  "volume": 12.345678,
  "open_time": "2026-02-17T12:00:00Z",
  "close_time": "2026-02-17T12:00:05Z",
  "is_closed": true
}
```

- `is_closed=false` — partial candle, updated on every trade
- `is_closed=true` — finalised candle, interval has elapsed

## TLS

The gRPC server supports optional TLS encryption. When no TLS flags are provided, both server and client default to insecure (plaintext) connections.

### Generate Self-Signed Certificates (development)

```bash
# Generate a CA key and certificate
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
  -keyout ca-key.pem -out ca-cert.pem -days 365 -nodes \
  -subj "/CN=hi-candles-ca"

# Generate a server key and certificate signing request
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
  -keyout server-key.pem -out server-req.pem -nodes \
  -subj "/CN=localhost"

# Sign the server certificate with the CA (include localhost SAN)
openssl x509 -req -in server-req.pem -CA ca-cert.pem -CAkey ca-key.pem \
  -CAcreateserial -out server-cert.pem -days 365 \
  -extfile <(printf "subjectAltName=DNS:localhost,IP:127.0.0.1")

# Clean up the signing request
rm server-req.pem
```

### Run with TLS

```bash
# Start the server with TLS
./bin/candles-server --tls-cert server-cert.pem --tls-key server-key.pem

# Connect the client using the CA certificate
./bin/candles-client --server localhost:50051 --tls-ca ca-cert.pem

# Or skip verification for quick testing (not recommended for production)
./bin/candles-client --server localhost:50051 --tls-skip-verify
```

### Behaviour

- **Both `--tls-cert` and `--tls-key` required** — the server returns an error if only one is provided.
- **Minimum TLS 1.2** — enforced on both server and client.
- **Insecure fallback** — when no TLS flags are set, the server logs a warning and runs without encryption, matching the default behaviour of most gRPC servers.

## Supported Instruments

| Instrument | Binance Symbol | Bybit Symbol | OKX Symbol |
| ---------- | -------------- | ------------ | ---------- |
| `BTC-USDT` | `btcusdt`      | `BTCUSDT`    | `BTC-USDT` |
| `ETH-USDT` | `ethusdt`      | `ETHUSDT`    | `ETH-USDT` |
| `SOL-USDT` | `solusdt`      | `SOLUSDT`    | `SOL-USDT` |

## Exchange Connector Details

All connectors implement the `exchange.Connector` interface and share common traits:

- **Automatic reconnection** with exponential backoff on connection failures or mid-stream disconnects
- **Trade normalisation** into a canonical `domain.Trade` struct
- **WebSocket keep-alive** via ping/pong mechanisms (varies per exchange)
- **Context-aware shutdown** for clean resource release

| Exchange | WebSocket Endpoint                               | Keep-alive Strategy                         |
| -------- | ------------------------------------------------ | ------------------------------------------- |
| Binance  | `wss://stream.binance.com:9443/stream?streams=…` | Client-side WebSocket pings every 30s       |
| Bybit    | `wss://stream.bybit.com/v5/public/spot`          | Application-level `{"op":"ping"}` every 20s |
| OKX      | `wss://ws.okx.com:8443/ws/v5/public`             | Server-initiated pings; client sends pongs  |

## Docker

Both images use multi-stage builds:

1. **Build stage** — `golang:1.25-alpine`
2. **Runtime stage** — `gcr.io/distroless/static-debian12` (minimal, no shell, ~2 MB base)

Binaries are statically compiled with `CGO_ENABLED=0` and stripped with `-ldflags="-s -w"`.

## Potential Enhancements

- [x] Benchmark testing
- [x] TLS support to grpc server
- [ ] grpc interceptors: recovery, logging and request ID
- [ ] Prometheus metrics endpoint
- [ ] Graceful drain for the subscription manager
- [ ] Structured error types
- [ ] go:generate directive for protobuf
- [ ] Health & Readiness probe for k8s
- [ ] Kubernetes manifests
- [ ] Github actions CI pipeline
