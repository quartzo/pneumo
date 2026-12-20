package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	towerpb "pneumo/pkg/pb/tower"
	"pneumo/pkg/tower"
	"pneumo/pkg/transport"
)

type envFlag map[string]string

func (e *envFlag) String() string {
	if e == nil || len(*e) == 0 {
		return ""
	}
	parts := make([]string, 0, len(*e))
	for k, v := range *e {
		parts = append(parts, k+"="+v)
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func (e *envFlag) Set(raw string) error {
	key, value, ok := strings.Cut(raw, "=")
	if !ok || key == "" {
		return fmt.Errorf("expected KEY=VALUE, got %q", raw)
	}
	if *e == nil {
		*e = make(map[string]string)
	}
	(*e)[key] = value
	return nil
}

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
	case "tower":
		err = runTower(os.Args[2:])
	case "node":
		err = runNode(os.Args[2:])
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
  pneumo tower -c <host.toml>
  pneumo up -c <node.toml> [--workdir DIR] [--env KEY=VALUE]... [--user USER] [--group GROUP]
  pneumo node enable  (--node <id> | -c <node.toml>) [--now] [--workdir DIR] [--env KEY=VALUE]... [--user USER] [--group GROUP]
  pneumo node disable --node <id> [--now]
  pneumo node start   --node <id>
  pneumo node stop    --node <id>
  pneumo node status
  pneumo tree [--redis redis://127.0.0.1:6379] [--node <node_id>]
  (node commands accept --redis and --redis-identity; defaults: redis://127.0.0.1:6379)`)
}

func runTower(args []string) error {
	fs := flag.NewFlagSet("tower", flag.ContinueOnError)
	configPath := fs.String("c", "", "path to the realm Tower host TOML")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *configPath == "" {
		return errors.New("tower: -c <host.toml> is required")
	}
	host, err := tower.LoadHostConfig(*configPath)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)
	daemon, err := tower.NewDaemon(host, logger)
	if err != nil {
		return err
	}
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	logger.Info("pneumo tower starting",
		"redis", host.RedisURL,
		"redis_identity", host.RedisIdentity,
		"config", *configPath,
	)
	if err := daemon.Run(sigCtx); err != nil {
		return err
	}
	logger.Info("pneumo tower stopped")
	return nil
}

func runUp(args []string) error {
	fs := flag.NewFlagSet("up", flag.ContinueOnError)
	configPath := fs.String("c", "", "path to the node TOML configuration")
	workDir := fs.String("workdir", "", "override node working directory")
	user := fs.String("user", "", "run node process as this user (requires Tower root)")
	group := fs.String("group", "", "run node process as this group (defaults to user's primary group)")
	var envs envFlag
	fs.Var(&envs, "env", "override node environment variable KEY=VALUE (repeatable)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *configPath == "" {
		return errors.New("up: -c <config.toml> is required")
	}
	raw, err := os.ReadFile(*configPath)
	if err != nil {
		return err
	}
	cfg, err := tower.ParseConfigWithoutEnvironment(string(raw))
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	startCtx, cancelStart := context.WithTimeout(sigCtx, cfg.BootTimeout.Duration+10*time.Second)
	resp, err := tower.StartNodeAdHocWithOptions(startCtx, cfg, string(raw), tower.NodeLaunchOptions{
		WorkDir: *workDir,
		Env:     envs,
		User:    *user,
		Group:   *group,
	})
	cancelStart()
	if err != nil {
		return err
	}
	if !resp.GetOk() {
		return fmt.Errorf("tower rejected start: %s", resp.GetError())
	}
	logger.Info("node started by tower", "node_id", resp.GetNodeId(), "node_instance_id", resp.GetNodeInstance(), "redis", cfg.RedisURL)
	<-sigCtx.Done()

	stopCtx, cancelStop := context.WithTimeout(context.Background(), 10*time.Second)
	sresp, err := tower.StopNodeAdHoc(stopCtx, cfg.RedisURL, cfg.RedisIdentity, resp.GetNodeId())
	cancelStop()
	if err != nil {
		return err
	}
	if !sresp.GetOk() {
		return fmt.Errorf("tower rejected stop: %s", sresp.GetError())
	}
	logger.Info("node stopped", "node_id", resp.GetNodeId())
	return nil
}

func runNode(args []string) error {
	if len(args) == 0 {
		return errors.New("node: expected enable, disable, start, stop, or status")
	}
	switch args[0] {
	case "enable":
		return runNodeEnable(args[1:])
	case "disable":
		return runNodeDisable(args[1:])
	case "start":
		return runNodeStart(args[1:])
	case "stop":
		return runNodeStop(args[1:])
	case "status", "list":
		return runNodeStatus(args[1:])
	default:
		return fmt.Errorf("node: unknown subcommand %q", args[0])
	}
}

func resolveIdentity(redisURL, identity string) (string, error) {
	if identity != "" {
		return identity, nil
	}
	return transport.DefaultRedisIdentity(redisURL)
}

func runNodeEnable(args []string) error {
	fs := flag.NewFlagSet("node enable", flag.ContinueOnError)
	alias := fs.String("node", "", "node alias")
	configPath := fs.String("c", "", "node TOML to store in the policy")
	now := fs.Bool("now", false, "start the node immediately")
	restart := fs.String("restart", "", "restart policy: never|on_failure|always")
	maxRestarts := fs.Int("max-restarts", 0, "max consecutive restarts before crash_loop (0 = default)")
	window := fs.Duration("window", 0, "stable running window that resets the failure count")
	backoff := fs.Duration("backoff", 0, "initial restart backoff")
	maxBackoff := fs.Duration("max-backoff", 0, "maximum restart backoff")
	workDir := fs.String("workdir", "", "persistent node working directory override")
	user := fs.String("user", "", "persistent node user override (requires Tower root)")
	group := fs.String("group", "", "persistent node group override (defaults to user's primary group)")
	var envs envFlag
	fs.Var(&envs, "env", "persistent node environment KEY=VALUE override (repeatable)")
	redisURL := fs.String("redis", transport.DefaultRedisURL, "Redis URL of the realm")
	identity := fs.String("redis-identity", "", "realm advertised identity (defaults from --redis)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *maxRestarts < 0 || *window < 0 || *backoff < 0 || *maxBackoff < 0 {
		return errors.New("node enable: policy values must not be negative")
	}
	configTOML := ""
	if *configPath != "" {
		raw, err := os.ReadFile(*configPath)
		if err != nil {
			return err
		}
		configTOML = string(raw)
	}
	if *alias == "" && configTOML == "" {
		return errors.New("node enable: --node or -c <node.toml> is required")
	}
	id, err := resolveIdentity(*redisURL, *identity)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := tower.EnableNodePolicy(ctx, *redisURL, id, *alias, configTOML, tower.NodePolicy{
		Restart:     *restart,
		MaxRestarts: int32(*maxRestarts),
		Window:      *window,
		Backoff:     *backoff,
		MaxBackoff:  *maxBackoff,
		WorkDir:     *workDir,
		Env:         envs,
		User:        *user,
		Group:       *group,
	}, *now)
	if err != nil {
		return err
	}
	if !resp.GetOk() {
		return fmt.Errorf("tower rejected enable: %s", resp.GetError())
	}
	fmt.Printf("enabled node %s\n", resp.GetNodeId())
	if *now {
		fmt.Printf("node %s start requested\n", resp.GetNodeId())
	}
	return nil
}

func runNodeDisable(args []string) error {
	fs := flag.NewFlagSet("node disable", flag.ContinueOnError)
	alias := fs.String("node", "", "node alias")
	now := fs.Bool("now", false, "stop the node immediately")
	redisURL := fs.String("redis", transport.DefaultRedisURL, "Redis URL of the realm")
	identity := fs.String("redis-identity", "", "realm advertised identity (defaults from --redis)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *alias == "" {
		return errors.New("node disable: --node is required")
	}
	id, err := resolveIdentity(*redisURL, *identity)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := tower.DisableNode(ctx, *redisURL, id, *alias, *now)
	if err != nil {
		return err
	}
	if !resp.GetOk() {
		return fmt.Errorf("tower rejected disable: %s", resp.GetError())
	}
	fmt.Printf("disabled node %s\n", resp.GetNodeId())
	return nil
}

func runNodeStart(args []string) error {
	fs := flag.NewFlagSet("node start", flag.ContinueOnError)
	alias := fs.String("node", "", "node alias")
	redisURL := fs.String("redis", transport.DefaultRedisURL, "Redis URL of the realm")
	identity := fs.String("redis-identity", "", "realm advertised identity (defaults from --redis)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *alias == "" {
		return errors.New("node start: --node is required")
	}
	id, err := resolveIdentity(*redisURL, *identity)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := tower.StartNode(ctx, *redisURL, id, *alias)
	if err != nil {
		return err
	}
	if !resp.GetOk() {
		return fmt.Errorf("tower rejected start: %s", resp.GetError())
	}
	fmt.Printf("started node %s (node_instance %d)\n", resp.GetNodeId(), resp.GetNodeInstance())
	return nil
}

func runNodeStop(args []string) error {
	fs := flag.NewFlagSet("node stop", flag.ContinueOnError)
	alias := fs.String("node", "", "node alias to stop")
	redisURL := fs.String("redis", transport.DefaultRedisURL, "Redis URL of the realm")
	identity := fs.String("redis-identity", "", "realm advertised identity (defaults from --redis)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *alias == "" {
		return errors.New("node stop: --node is required")
	}
	id, err := resolveIdentity(*redisURL, *identity)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := tower.StopNodeAdHoc(ctx, *redisURL, id, *alias)
	if err != nil {
		return err
	}
	if !resp.GetOk() {
		return fmt.Errorf("tower rejected stop: %s", resp.GetError())
	}
	fmt.Printf("stopped node %s\n", *alias)
	return nil
}

func runNodeStatus(args []string) error {
	fs := flag.NewFlagSet("node status", flag.ContinueOnError)
	redisURL := fs.String("redis", transport.DefaultRedisURL, "Redis URL of the realm")
	identity := fs.String("redis-identity", "", "realm advertised identity (defaults from --redis)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	id, err := resolveIdentity(*redisURL, *identity)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := tower.ListControllerNodes(ctx, *redisURL, id)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "NODE\tRUNNING\tENABLED\tSTATE\tRESTART\tFAILURES\tRESTARTS\tNEXT\tINSTANCE")
	for _, node := range resp.GetNodes() {
		instance := "-"
		if node.GetRunning() {
			instance = fmt.Sprintf("%016x", node.GetNodeInstance())
		}
		next := "-"
		if ms := node.GetNextRestartInMs(); ms > 0 {
			next = (time.Duration(ms) * time.Millisecond).String()
		}
		fmt.Fprintf(w, "%s\t%t\t%t\t%s\t%s\t%d\t%d\t%s\t%s\n",
			node.GetNodeId(), node.GetRunning(), node.GetAutoStart(), node.GetState(), node.GetRestart(),
			node.GetConsecutiveFailures(), node.GetRestarts(), next, instance)
	}
	return w.Flush()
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
