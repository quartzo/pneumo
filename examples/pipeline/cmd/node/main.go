package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"pneumo/examples/pipeline"
	"pneumo/pkg/tower"
)

// pipeline-node is the executable for the example pipeline nodes. The local
// Tower launches it with PNEUMO_* bootstrap variables and a materialized node
// config path; the binary itself only registers the actor factories.
func main() {
	configPath := flag.String("c", "", "node TOML path (defaults to PNEUMO_NODE_CONFIG)")
	flag.Parse()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)
	if err := tower.RunNode(context.Background(), tower.NodeOptions{
		ConfigPath: *configPath,
		Factories:  pipeline.Factories(),
		Logger:     logger,
	}); err != nil {
		fmt.Fprintln(os.Stderr, "pipeline-node:", err)
		os.Exit(1)
	}
}
