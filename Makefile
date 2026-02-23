.PHONY: all build test bench lint proto clean docker-build docker-up docker-down

BIN_DIR   := bin
SERVER    := $(BIN_DIR)/candles-server
CLIENT    := $(BIN_DIR)/candles-client
GO_FILES  := $(shell find . -name '*.go' -not -path './gen/*')

all: lint test build

build: $(SERVER) $(CLIENT)

$(SERVER): $(GO_FILES)
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -ldflags="-s -w" -o $@ ./cmd/server

$(CLIENT): $(GO_FILES)
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 go build -ldflags="-s -w" -o $@ ./cmd/client

proto:
	buf lint
	buf generate

test:
	go test ./... -count=1 -race

bench:
	go test ./... -bench=. -benchmem -count=3 -run=^$

lint:
	go vet ./...

docker-build:
	docker compose build

docker-up:
	docker compose up --build

docker-down:
	docker compose down

clean:
	rm -rf $(BIN_DIR)
