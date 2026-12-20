package tower

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	"pneumo/pkg/registry"
	"pneumo/pkg/transport"
)

// NodeOptions configures one node process.
type NodeOptions struct {
	// ConfigPath overrides PNEUMO_NODE_CONFIG for standalone/local use. When
	// the Tower launches the executable it materializes the config file and
	// passes its path through PNEUMO_NODE_CONFIG.
	ConfigPath string
	Factories  map[string]actor.Factory
	Logger     *slog.Logger
}

// RunNode starts the runtime of one node process. Identity and realm endpoint
// are taken from the environment issued by the local Tower:
//
//	PNEUMO_NODE_CONFIG       path to the node TOML
//	PNEUMO_NODE_ID           operator-facing node alias
//	PNEUMO_NODE_INSTANCE     Tower-issued node instance ID
//	PNEUMO_REALM             optional realm decimal check
//	PNEUMO_REDIS_URL         realm Redis URL
//	PNEUMO_REDIS_IDENTITY    realm advertised Redis identity
//
// The node process never allocates its own node_instance_id. It owns its
// transport, registry, actor runtime, metrics listener and supervisor tree,
// and exits on SIGINT/SIGTERM or when an application root terminates.
func RunNode(ctx context.Context, opts NodeOptions) error {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	configPath := opts.ConfigPath
	if configPath == "" {
		configPath = os.Getenv("PNEUMO_NODE_CONFIG")
	}
	if configPath == "" {
		return fmt.Errorf("tower: PNEUMO_NODE_CONFIG is required")
	}
	raw, err := os.ReadFile(configPath)
	if err != nil {
		return fmt.Errorf("tower: read node config: %w", err)
	}
	cfg, err := ParseConfigWithoutEnvironment(string(raw))
	if err != nil {
		return err
	}
	if alias := os.Getenv("PNEUMO_NODE_ID"); alias != "" && alias != cfg.NodeID {
		return fmt.Errorf("tower: PNEUMO_NODE_ID %q does not match config node_id %q", alias, cfg.NodeID)
	}
	if rawURL := os.Getenv("PNEUMO_REDIS_URL"); rawURL != "" {
		cfg.RedisURL = rawURL
	}
	if rawIdentity := os.Getenv("PNEUMO_REDIS_IDENTITY"); rawIdentity != "" {
		cfg.RedisIdentity = rawIdentity
	}
	realm, err := transport.RedisRealmFromIdentity(cfg.RedisIdentity)
	if err != nil {
		return fmt.Errorf("tower: redis identity: %w", err)
	}
	if rawRealm := os.Getenv("PNEUMO_REALM"); rawRealm != "" {
		want, err := strconv.ParseUint(rawRealm, 10, 64)
		if err != nil || want != realm {
			return fmt.Errorf("tower: PNEUMO_REALM %q does not match redis identity realm %d", rawRealm, realm)
		}
	}
	rawInstance := os.Getenv("PNEUMO_NODE_INSTANCE")
	if rawInstance == "" {
		return fmt.Errorf("tower: PNEUMO_NODE_INSTANCE is required")
	}
	nodeInstance, err := strconv.ParseUint(rawInstance, 10, 64)
	if err != nil || nodeInstance == 0 {
		return fmt.Errorf("tower: invalid PNEUMO_NODE_INSTANCE %q", rawInstance)
	}
	workDir, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("tower: getwd: %w", err)
	}
	cfg.WorkDir = workDir
	// The Tower already applied node/policy env to this process; the
	// effective environment is the process environment itself.
	cfg.Env = nil

	sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	metrics := observability.NewMetrics(cfg.NodeID)
	ln, err := net.Listen("tcp", cfg.MetricsAddr)
	if err != nil {
		return fmt.Errorf("tower: metrics listen %s: %w", cfg.MetricsAddr, err)
	}
	metricsSrv := &http.Server{Handler: metrics.Handler()}
	go func() {
		if err := metricsSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("node metrics server stopped", "node_id", cfg.NodeID, "err", err)
		}
	}()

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
		closeMetricsServer(metricsSrv, ln)
		return err
	}
	if err := tr.Start(sigCtx); err != nil {
		_ = tr.Close()
		closeMetricsServer(metricsSrv, ln)
		return err
	}

	rt := actor.NewRuntime(realm, nodeInstance, cfg.NodeID, tr, metrics)
	reg := registry.NewService(rt)
	rt.SetNameRegistry(reg)
	tw, err := New(Options{
		Config:           cfg,
		Runtime:          rt,
		Metrics:          metrics,
		Bus:              observability.NewEventBus(),
		Factories:        opts.Factories,
		Logger:           logger,
		DisableDirectory: true,
	})
	if err == nil {
		err = tw.Boot(sigCtx)
	}
	if err != nil {
		if tw != nil {
			tw.Shutdown()
		}
		reg.Close()
		_ = tr.Close()
		closeMetricsServer(metricsSrv, ln)
		return err
	}
	logger.Info("pneumo node started", "node_id", cfg.NodeID, "node_instance_id", nodeInstance, "pid", os.Getpid())

	var runErr error
	select {
	case <-sigCtx.Done():
	case appID := <-tw.RootDone():
		runErr = fmt.Errorf("tower: application %s terminated", appID)
		logger.Error("application root terminated; exiting node process", "node_id", cfg.NodeID, "application", appID)
	}

	tw.Shutdown()
	reg.Close()
	_ = tr.Close()
	closeMetricsServer(metricsSrv, ln)
	logger.Info("pneumo node stopped", "node_id", cfg.NodeID, "node_instance_id", nodeInstance)
	return runErr
}

func closeMetricsServer(srv *http.Server, ln net.Listener) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = srv.Shutdown(ctx)
	cancel()
	_ = ln.Close()
}
