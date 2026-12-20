GO ?= go
BIN := bin
CLI := $(BIN)/pneumo
NODE_BIN := $(BIN)/pipeline-node

.PHONY: build test run-monolith run-node-a run-node-b tree clean

build:
	$(GO) build -o $(CLI) ./cmd/pneumo
	$(GO) build -o $(NODE_BIN) ./examples/pipeline/cmd/node

test:
	$(GO) test -race ./...

run-monolith: build
	$(CLI) up -c examples/pipeline/pneumo.monolith.toml

run-node-a: build
	$(CLI) up -c examples/pipeline/pneumo.node-a.toml

run-node-b: build
	$(CLI) up -c examples/pipeline/pneumo.node-b.toml

tree: build
	$(CLI) tree --addr 127.0.0.1:7100

clean:
	rm -rf $(BIN)
