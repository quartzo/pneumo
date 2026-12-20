package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"pneumo/examples/pipeline"
	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	"pneumo/pkg/registry"
	"pneumo/pkg/tower"
	"pneumo/pkg/transport"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "up":
		err = runUp(os.Args[2:])
	case "tree":
		err = runTree(os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "pneumo:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  pneumo up -c <config.toml>
  pneumo tree [--addr <node_transport_addr>]`)
}

func runUp(args []string) error {
	fs := flag.NewFlagSet("up", flag.ContinueOnError)
	configPath := fs.String("c", "", "path to the node TOML configuration")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *configPath == "" {
		return errors.New("up: -c <config.toml> is required")
	}
	cfg, err := tower.LoadConfig(*configPath)
	if err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	metrics := observability.NewMetrics(cfg.NodeID)
	nameRegistry := registry.NewService()
	defer nameRegistry.Close()
	tr, err := transport.NewQUIC(transport.QUICConfig{
		NodeID:     cfg.NodeID,
		ListenAddr: cfg.ListenAddr,
		Peers:      cfg.PeerMap(),
		TLS: transport.TLSFiles{
			CertFile: cfg.TLS.CertFile,
			KeyFile:  cfg.TLS.KeyFile,
			CAFile:   cfg.TLS.CAFile,
		},
		Logger: logger,
	})
	if err != nil {
		return err
	}
	rt := actor.NewRuntime(cfg.NodeID, tr, metrics)
	rt.SetNameRegistry(nameRegistry)
	bus := observability.NewEventBus()
	tw, err := tower.New(tower.Options{
		Config:    cfg,
		Runtime:   rt,
		Metrics:   metrics,
		Bus:       bus,
		Factories: pipeline.Factories(),
		Logger:    logger,
	})
	if err != nil {
		return err
	}

	transportCtx, stopTransport := context.WithCancel(context.Background())
	defer stopTransport()
	if err := tr.Start(transportCtx); err != nil {
		return err
	}
	defer tr.Close()

	metricsLn, err := net.Listen("tcp", cfg.MetricsAddr)
	if err != nil {
		return fmt.Errorf("metrics listen %s: %w", cfg.MetricsAddr, err)
	}
	metricsSrv := &http.Server{Handler: metrics.Handler()}
	go func() {
		if err := metricsSrv.Serve(metricsLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server stopped", "err", err)
		}
	}()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = metricsSrv.Shutdown(ctx)
	}()

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	logger.Info("pneumo node starting",
		"node_id", cfg.NodeID,
		"quic", cfg.ListenAddr,
		"metrics", cfg.MetricsAddr,
		"config", *configPath,
	)
	if err := tw.Run(sigCtx); err != nil {
		return err
	}
	logger.Info("pneumo node stopped", "node_id", cfg.NodeID)
	return nil
}

func runTree(args []string) error {
	fs := flag.NewFlagSet("tree", flag.ContinueOnError)
	addr := fs.String("addr", tower.DefaultListenAddr, "node actor transport address")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := tower.GetTree(ctx, *addr)
	if err != nil {
		return err
	}

	fmt.Printf("node %s\n", resp.NodeId)
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "APP\tSUPERVISOR\tACTOR\tMAILBOX_ID\tTYPE\tSTATE\tEPOCH\tDEPTH\tRESTARTS")
	lastApp := ""
	lastSupervisor := ""
	for _, a := range resp.Actors {
		app := a.ApplicationId
		sup := a.SupervisorId
		if app == lastApp {
			app = ""
			if sup == lastSupervisor {
				sup = ""
			}
		}
		lastApp = a.ApplicationId
		lastSupervisor = a.SupervisorId
		fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\t%s\t%d\t%d\t%d\n",
			app, sup, a.ActorName, a.ActorId, a.ActorType, a.State, a.Epoch, a.MailboxDepth, a.Restarts)
	}
	return w.Flush()
}
