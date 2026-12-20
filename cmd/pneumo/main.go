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
	"sort"
	"syscall"
	"text/tabwriter"
	"time"

	"pneumo/examples/pipeline"
	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	towerpb "pneumo/pkg/pb/tower"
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
  pneumo tree [--redis redis://127.0.0.1:6379] [--node <node_id>]`)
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

	realm, err := transport.RedisRealmFromIdentity(cfg.RedisIdentity)
	if err != nil {
		return err
	}
	nodeInstance := transport.RandomNodeInstanceID()
	metrics := observability.NewMetrics(cfg.NodeID)
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL:          cfg.RedisURL,
		Identity:     cfg.RedisIdentity,
		Realm:        realm,
		NodeInstance: nodeInstance,
		NodeAlias:    cfg.NodeID,
		Peers:        cfg.PeerURLs(),
		Seeds:        cfg.DiscoverySeeds,
		Logger:       logger,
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

	rt := actor.NewRuntime(realm, nodeInstance, cfg.NodeID, tr, metrics)
	nameRegistry := registry.NewService(rt)
	defer nameRegistry.Close()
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
		"node_instance_id", nodeInstance,
		"realm_id", fmt.Sprintf("%016x", realm),
		"redis", cfg.RedisURL,
		"redis_identity", cfg.RedisIdentity,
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
	redisURL := fs.String("redis", transport.DefaultRedisURL, "Redis URL of the Tower realm")
	nodeAlias := fs.String("node", "", "node alias to query (default: all registered nodes)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var aliases []string
	if *nodeAlias != "" {
		aliases = []string{*nodeAlias}
	} else {
		nodes, err := tower.ListNodes(ctx, *redisURL)
		if err != nil {
			return err
		}
		if len(nodes) == 0 {
			return errors.New("tree: no nodes registered in this Redis realm")
		}
		for alias := range nodes {
			aliases = append(aliases, alias)
		}
		sort.Strings(aliases)
	}
	for _, alias := range aliases {
		resp, err := tower.GetTree(ctx, *redisURL, alias)
		if err != nil {
			return fmt.Errorf("tree %s: %w", alias, err)
		}
		printTree(resp)
	}
	return nil
}

func printTree(resp *towerpb.GetTreeResponse) {
	fmt.Printf("node %s\n", resp.GetNodeId())
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "APP\tSUPERVISOR\tACTOR\tMAILBOX_ID\tTYPE\tSTATE\tNODE_INSTANCE\tDEPTH\tRESTARTS")
	lastApp := ""
	lastSupervisor := ""
	for _, a := range resp.GetActors() {
		app := a.GetApplicationId()
		sup := a.GetSupervisorId()
		if app == lastApp {
			app = ""
			if sup == lastSupervisor {
				sup = ""
			}
		}
		lastApp = a.GetApplicationId()
		lastSupervisor = a.GetSupervisorId()
		fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\t%s\t%016x\t%d\t%d\n",
			app, sup, a.GetActorName(), a.GetActorId(), a.GetActorType(), a.GetState(), a.GetNodeInstanceId(), a.GetMailboxDepth(), a.GetRestarts())
	}
	_ = w.Flush()
}
