GO ?= go
PROTOC ?= protoc
BIN := bin
CLI := $(BIN)/pneumo
NODE_BIN := $(BIN)/pipeline-node

.PHONY: proto build test run-monolith run-node-a run-node-b tree clean

proto:
	$(GO) build -o $(BIN)/protoc-gen-pneumo ./cmd/protoc-gen-pneumo
	PATH="$(CURDIR)/$(BIN):$$PATH" $(PROTOC) -I proto \
		--go_out=. --go_opt=module=pneumo \
		proto/envelope.proto proto/tower.proto proto/pipeline.proto proto/registry.proto proto/directory.proto proto/nodecontrol.proto
	PATH="$(CURDIR)/$(BIN):$$PATH" $(PROTOC) -I proto \
		--pneumo_out=. --pneumo_opt=module=pneumo \
		proto/pipeline.proto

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
