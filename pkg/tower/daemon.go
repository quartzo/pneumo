package tower

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/BurntSushi/toml"
	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	nodecontrolpb "pneumo/pkg/pb/nodecontrol"
	"pneumo/pkg/transport"
)

const (
	nodeRestartNever     = "never"
	nodeRestartOnFailure = "on_failure"
	nodeRestartAlways    = "always"

	defaultNodeRestart     = nodeRestartOnFailure
	defaultNodeMaxRestarts = 5
	defaultNodeWindow      = 60 * time.Second
	defaultNodeBackoff     = time.Second
	defaultNodeMaxBackoff  = 60 * time.Second
)

const (
	nodeStateStopped   = "stopped"
	nodeStateRunning   = "running"
	nodeStateBackoff   = "backoff"
	nodeStateCrashLoop = "crash_loop"
	nodeStateFailed    = "failed"
)

// HostConfig is the persistent boot policy of a realm Tower host.
type HostConfig struct {
	RedisURL       string           `toml:"redis_url"`
	RedisIdentity  string           `toml:"redis_identity"`
	DiscoverySeeds []string         `toml:"discovery_seeds"`
	Nodes          []HostNodePolicy `toml:"node"`
	PolicyFile     string           `toml:"policy_file"`
	Dir            string           `toml:"-"`
}

type HostNodePolicy struct {
	Config      string            `toml:"config"`
	AutoStart   bool              `toml:"auto_start"`
	Restart     string            `toml:"restart"`
	MaxRestarts *int              `toml:"max_restarts"`
	Window      Duration          `toml:"window"`
	Backoff     Duration          `toml:"backoff"`
	MaxBackoff  Duration          `toml:"max_backoff"`
	WorkDir     string            `toml:"work_dir"`
	Env         map[string]string `toml:"env"`
	User        string            `toml:"user"`
	Group       string            `toml:"group"`
}

func LoadHostConfig(path string) (*HostConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg HostConfig
	if _, err := toml.Decode(string(data), &cfg); err != nil {
		return nil, fmt.Errorf("tower: decode host config: %w", err)
	}
	cfg.Dir = filepath.Dir(path)
	if cfg.PolicyFile == "" {
		cfg.PolicyFile = path + ".policy.json"
	}
	if cfg.RedisURL == "" {
		cfg.RedisURL = transport.DefaultRedisURL
	}
	if cfg.RedisIdentity == "" {
		identity, err := transport.DefaultRedisIdentity(cfg.RedisURL)
		if err != nil {
			return nil, err
		}
		cfg.RedisIdentity = identity
	}
	if _, err := transport.RedisRealmFromIdentity(cfg.RedisIdentity); err != nil {
		return nil, fmt.Errorf("tower: redis_identity: %w", err)
	}
	for _, seed := range cfg.DiscoverySeeds {
		if _, _, err := transport.RedisIdentity(seed); err != nil {
			return nil, fmt.Errorf("tower: discovery seed %q: %w", seed, err)
		}
	}
	seen := make(map[string]bool)
	for i := range cfg.Nodes {
		if cfg.Nodes[i].Config == "" {
			return nil, fmt.Errorf("tower: host node policy requires config")
		}
		if cfg.Nodes[i].MaxRestarts != nil && *cfg.Nodes[i].MaxRestarts <= 0 {
			return nil, fmt.Errorf("tower: host node policy %q: max_restarts must be positive", cfg.Nodes[i].Config)
		}
		if _, err := policyEntryFromHost("validation", "", cfg.Nodes[i]); err != nil {
			return nil, fmt.Errorf("tower: host node policy %q: %w", cfg.Nodes[i].Config, err)
		}
		if !filepath.IsAbs(cfg.Nodes[i].Config) {
			cfg.Nodes[i].Config = filepath.Join(cfg.Dir, cfg.Nodes[i].Config)
		}
		if seen[cfg.Nodes[i].Config] {
			return nil, fmt.Errorf("tower: duplicate host node policy %q", cfg.Nodes[i].Config)
		}
		seen[cfg.Nodes[i].Config] = true
	}
	return &cfg, nil
}

// Daemon is the realm Tower host. It owns the reserved realm system actors
// (DirectoryActor and controller), generates node_instance IDs, starts/stops
// in-process node runtimes according to its persistent policy or an ad-hoc
// StartNodeRequest, and is the only component allowed to launch nodes.
type Daemon struct {
	host  *HostConfig
	realm uint64
	log   *slog.Logger
	now   func() time.Time

	tr  *transport.Redis
	rt  *actor.Runtime
	dir *directoryActor

	controllerMailbox *actor.Mailbox
	controllerCancel  context.CancelFunc
	controllerDone    chan struct{}

	// opMu serializes node lifecycle operations (launch, stop, failure
	// handling and scheduled restarts). It is always acquired before mu.
	opMu sync.Mutex

	mu     sync.Mutex
	units  map[string]*nodeUnit
	health map[string]*nodeHealth
	closed bool

	policyMu sync.Mutex
	policy   map[string]*policyEntry

	readyOnce sync.Once
	ready     chan struct{}
}

type policyEntry struct {
	NodeID       string            `json:"node_id"`
	ConfigTOML   string            `json:"config_toml"`
	AutoStart    bool              `json:"auto_start"`
	Restart      string            `json:"restart"`
	MaxRestarts  int               `json:"max_restarts"`
	WindowMS     int64             `json:"window_ms"`
	BackoffMS    int64             `json:"backoff_ms"`
	MaxBackoffMS int64             `json:"max_backoff_ms"`
	WorkDir      string            `json:"work_dir,omitempty"`
	Env          map[string]string `json:"env,omitempty"`
	User         string            `json:"user,omitempty"`
	Group        string            `json:"group,omitempty"`
}

type nodeLaunchOverrides struct {
	WorkDir string
	Env     map[string]string
	User    string
	Group   string
}

type nodeRestartPolicy struct {
	Restart     string
	MaxRestarts int
	Window      time.Duration
	Backoff     time.Duration
	MaxBackoff  time.Duration
}

func defaultPolicyEntry(nodeID, configTOML string, autoStart bool) *policyEntry {
	return &policyEntry{
		NodeID:       nodeID,
		ConfigTOML:   configTOML,
		AutoStart:    autoStart,
		Restart:      defaultNodeRestart,
		MaxRestarts:  defaultNodeMaxRestarts,
		WindowMS:     defaultNodeWindow.Milliseconds(),
		BackoffMS:    defaultNodeBackoff.Milliseconds(),
		MaxBackoffMS: defaultNodeMaxBackoff.Milliseconds(),
	}
}

func policyEntryFromHost(nodeID, configTOML string, p HostNodePolicy) (*policyEntry, error) {
	entry := defaultPolicyEntry(nodeID, configTOML, p.AutoStart)
	if p.Restart != "" {
		entry.Restart = p.Restart
	}
	if p.MaxRestarts != nil {
		entry.MaxRestarts = *p.MaxRestarts
	}
	if p.Window.Duration != 0 {
		if p.Window.Duration < time.Millisecond {
			return nil, fmt.Errorf("window must be at least 1ms")
		}
		entry.WindowMS = p.Window.Duration.Milliseconds()
	}
	if p.Backoff.Duration != 0 {
		if p.Backoff.Duration < time.Millisecond {
			return nil, fmt.Errorf("backoff must be at least 1ms")
		}
		entry.BackoffMS = p.Backoff.Duration.Milliseconds()
	}
	if p.MaxBackoff.Duration != 0 {
		if p.MaxBackoff.Duration < time.Millisecond {
			return nil, fmt.Errorf("max_backoff must be at least 1ms")
		}
		entry.MaxBackoffMS = p.MaxBackoff.Duration.Milliseconds()
	}
	entry.WorkDir = p.WorkDir
	entry.User = p.User
	entry.Group = p.Group
	if len(p.Env) > 0 {
		entry.Env = make(map[string]string, len(p.Env))
		for k, v := range p.Env {
			entry.Env[k] = v
		}
	}
	if err := entry.normalize(); err != nil {
		return nil, err
	}
	return entry, nil
}

func (e *policyEntry) normalize() error {
	if e.Restart == "" {
		e.Restart = defaultNodeRestart
	}
	switch e.Restart {
	case nodeRestartNever, nodeRestartOnFailure, nodeRestartAlways:
	default:
		return fmt.Errorf("invalid restart policy %q (want never, on_failure, or always)", e.Restart)
	}
	if e.MaxRestarts == 0 {
		e.MaxRestarts = defaultNodeMaxRestarts
	} else if e.MaxRestarts < 0 {
		return fmt.Errorf("max_restarts must be positive")
	}
	if e.WindowMS == 0 {
		e.WindowMS = defaultNodeWindow.Milliseconds()
	} else if e.WindowMS < 0 {
		return fmt.Errorf("window_ms must be positive")
	}
	if e.BackoffMS == 0 {
		e.BackoffMS = defaultNodeBackoff.Milliseconds()
	} else if e.BackoffMS < 0 {
		return fmt.Errorf("backoff_ms must be positive")
	}
	if e.MaxBackoffMS == 0 {
		e.MaxBackoffMS = defaultNodeMaxBackoff.Milliseconds()
	} else if e.MaxBackoffMS < 0 {
		return fmt.Errorf("max_backoff_ms must be positive")
	}
	if e.MaxBackoffMS < e.BackoffMS {
		return fmt.Errorf("max_backoff_ms must be >= backoff_ms")
	}
	if e.Group != "" && e.User == "" {
		return fmt.Errorf("group requires user")
	}
	return validateEnv(e.Env)
}

func (e *policyEntry) launchOverrides() nodeLaunchOverrides {
	out := nodeLaunchOverrides{WorkDir: e.WorkDir, User: e.User, Group: e.Group}
	if len(e.Env) > 0 {
		out.Env = make(map[string]string, len(e.Env))
		for k, v := range e.Env {
			out.Env[k] = v
		}
	}
	return out
}

func (e *policyEntry) restartPolicy() nodeRestartPolicy {
	return nodeRestartPolicy{
		Restart:     e.Restart,
		MaxRestarts: e.MaxRestarts,
		Window:      time.Duration(e.WindowMS) * time.Millisecond,
		Backoff:     time.Duration(e.BackoffMS) * time.Millisecond,
		MaxBackoff:  time.Duration(e.MaxBackoffMS) * time.Millisecond,
	}
}

func (e *policyEntry) clone() *policyEntry {
	if e == nil {
		return nil
	}
	cp := *e
	if len(e.Env) > 0 {
		cp.Env = make(map[string]string, len(e.Env))
		for k, v := range e.Env {
			cp.Env[k] = v
		}
	}
	return &cp
}

type nodeHealth struct {
	state       string
	failures    int
	restarts    int
	nextRestart time.Time
	timer       *time.Timer
	stableTimer *time.Timer
	gen         uint64
}

type nodeUnit struct {
	alias        string
	nodeInstance uint64
	cmd          *exec.Cmd
	configPath   string
	procDone     chan struct{}
	exitErr      error
	drainTimeout time.Duration
}

func NewDaemon(host *HostConfig, logger *slog.Logger) (*Daemon, error) {
	if host == nil {
		return nil, fmt.Errorf("tower: host config is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	realm, err := transport.RedisRealmFromIdentity(host.RedisIdentity)
	if err != nil {
		return nil, err
	}
	nodeInstance := transport.RandomNodeInstanceID()
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL:          host.RedisURL,
		Identity:     host.RedisIdentity,
		Realm:        realm,
		NodeInstance: nodeInstance,
		Seeds:        host.DiscoverySeeds,
		Logger:       logger,
	})
	if err != nil {
		return nil, err
	}
	return &Daemon{
		host:   host,
		realm:  realm,
		log:    logger,
		now:    time.Now,
		tr:     tr,
		units:  make(map[string]*nodeUnit),
		health: make(map[string]*nodeHealth),
		policy: make(map[string]*policyEntry),
		ready:  make(chan struct{}),
	}, nil
}

// Ready is closed once the controller/DirectoryActor are serving and the
// persistent auto-start policy has been applied.
func (d *Daemon) Ready() <-chan struct{} { return d.ready }

func (d *Daemon) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := d.tr.Start(runCtx); err != nil {
		return err
	}
	d.rt = actor.NewRuntime(d.realm, transport.RandomNodeInstanceID(), "tower", d.tr, actor.NoopMetrics{})

	dummyCfg := &Config{
		NodeID:         "tower",
		RedisURL:       d.host.RedisURL,
		RedisIdentity:  d.host.RedisIdentity,
		DiscoverySeeds: d.host.DiscoverySeeds,
	}
	d.dir = newDirectoryActor(d.rt, dummyCfg, d.log)

	// Reserved realm controller mailbox: (realm, 0, SystemTowerControllerActorID).
	d.controllerMailbox = d.rt.NewMailbox("tower-controller", d.rt.Epoch())
	d.rt.RegisterSystemLocal(actor.SystemTowerControllerActorID, "__tower_controller", "tower-controller", d.controllerMailbox)
	ctrlCtx, ctrlCancel := context.WithCancel(runCtx)
	d.controllerCancel = ctrlCancel
	d.controllerDone = make(chan struct{})
	loop := &actor.Loop{
		ActorID:   actor.SystemTowerControllerActorID,
		ActorType: "tower-controller",
		NodeID:    "tower",
		Mailbox:   d.controllerMailbox,
		Handler:   actor.HandlerFunc(d.handleControl),
		Metrics:   actor.NoopMetrics{},
	}
	go func() {
		defer close(d.controllerDone)
		_ = loop.Run(ctrlCtx)
	}()

	// Persistent boot policy: dynamic policy file first, then static host
	// entries for nodes not explicitly overridden there.
	d.loadPolicy()
	for _, policy := range d.host.Nodes {
		raw, err := os.ReadFile(policy.Config)
		if err != nil {
			d.log.Error("host policy: read node config failed", "config", policy.Config, "err", err)
			continue
		}
		cfg, err := ParseConfigWithoutEnvironment(string(raw))
		if err != nil {
			d.log.Error("host policy: invalid node config", "config", policy.Config, "err", err)
			continue
		}
		entry, err := policyEntryFromHost(cfg.NodeID, string(raw), policy)
		if err != nil {
			d.log.Error("host policy: invalid node policy", "config", policy.Config, "err", err)
			continue
		}
		d.policyMu.Lock()
		if existing, exists := d.policy[cfg.NodeID]; exists {
			// Static host policy is the authoritative unit definition; the
			// policy sidecar overrides its enable/restart policy state.
			existing.ConfigTOML = string(raw)
		} else {
			d.policy[cfg.NodeID] = entry
		}
		d.policyMu.Unlock()
	}
	d.policyMu.Lock()
	autoStart := make([]*policyEntry, 0, len(d.policy))
	for _, entry := range d.policy {
		if entry.AutoStart {
			autoStart = append(autoStart, entry.clone())
		}
	}
	d.policyMu.Unlock()
	sort.Slice(autoStart, func(i, j int) bool { return autoStart[i].NodeID < autoStart[j].NodeID })
	for _, entry := range autoStart {
		d.autoStartNode(entry)
	}
	d.readyOnce.Do(func() { close(d.ready) })

	<-ctx.Done()
	d.shutdown(runCtx)
	return nil
}

func (d *Daemon) autoStartNode(entry *policyEntry) {
	d.opMu.Lock()
	defer d.opMu.Unlock()
	if _, err := d.startUnitOp(context.Background(), entry.ConfigTOML, false, entry.launchOverrides()); err != nil {
		d.log.Error("host policy: auto-start failed", "node_id", entry.NodeID, "err", err)
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.closed {
			return
		}
		rs := d.healthForLocked(entry.NodeID)
		d.scheduleFailureLocked(entry.NodeID, entry, rs, "auto-start: "+err.Error(), true)
	}
}

func (d *Daemon) shutdown(_ context.Context) {
	d.opMu.Lock()
	d.mu.Lock()
	d.closed = true
	for _, rs := range d.health {
		if rs.timer != nil {
			rs.timer.Stop()
			rs.timer = nil
		}
		if rs.stableTimer != nil {
			rs.stableTimer.Stop()
			rs.stableTimer = nil
		}
		rs.gen++
	}
	aliases := make([]string, 0, len(d.units))
	for alias := range d.units {
		aliases = append(aliases, alias)
	}
	d.mu.Unlock()
	sort.Strings(aliases)
	for _, alias := range aliases {
		if err := d.stopUnitOp(alias, false); err != nil {
			d.log.Error("stop node failed", "node_id", alias, "err", err)
		}
	}
	d.opMu.Unlock()

	if d.dir != nil {
		d.dir.close()
	}
	if d.controllerCancel != nil {
		d.controllerCancel()
	}
	if d.controllerMailbox != nil {
		d.controllerMailbox.Close()
	}
	if d.controllerDone != nil {
		<-d.controllerDone
	}
	if d.rt != nil {
		d.rt.RemoveSystemLocal(actor.SystemTowerControllerActorID)
	}
	_ = d.tr.Close()
}

func (d *Daemon) replyControl(target *nodecontrolpb.ReplyTarget, resp proto.Message) {
	if target == nil || target.GetActor() == 0 || resp == nil {
		return
	}
	ref := actor.ActorRef{
		Realm:   target.GetRealm(),
		Node:    target.GetNode(),
		ActorID: actor.ActorID(target.GetActor()),
	}
	actor.Tell(d.rt.Target(ref), resp)
}

func (d *Daemon) handleControl(_ context.Context, msg *actor.Message) error {
	switch payload := msg.Payload.(type) {
	case *nodecontrolpb.StartNodeRequest:
		configTOML := payload.GetConfigToml()
		overrides := nodeLaunchOverrides{
			WorkDir: payload.GetWorkDir(),
			Env:     payload.GetEnv(),
			User:    payload.GetUser(),
			Group:   payload.GetGroup(),
		}
		if configTOML == "" {
			entry := d.policyFor(payload.GetNodeId())
			if entry == nil {
				d.replyControl(payload.GetReplyTo(), &nodecontrolpb.StartNodeResponse{Ok: false, Error: fmt.Sprintf("node %q is not configured", payload.GetNodeId())})
				return nil
			}
			configTOML = entry.ConfigTOML
			overrides = entry.launchOverrides()
		}
		unit, err := d.startUnit(context.Background(), configTOML, true, overrides)
		if err != nil {
			d.replyControl(payload.GetReplyTo(), &nodecontrolpb.StartNodeResponse{Ok: false, Error: err.Error()})
			return nil
		}
		d.replyControl(payload.GetReplyTo(), &nodecontrolpb.StartNodeResponse{Ok: true, NodeId: unit.alias, NodeInstance: unit.nodeInstance})

	case *nodecontrolpb.EnableNodeRequest:
		resp, err := d.enablePolicy(payload)
		if err != nil {
			resp = &nodecontrolpb.PolicyResponse{Ok: false, NodeId: payload.GetNodeId(), Error: err.Error()}
		}
		d.replyControl(payload.GetReplyTo(), resp)

	case *nodecontrolpb.DisableNodeRequest:
		resp, err := d.disablePolicy(payload)
		if err != nil {
			resp = &nodecontrolpb.PolicyResponse{Ok: false, NodeId: payload.GetNodeId(), Error: err.Error()}
		}
		d.replyControl(payload.GetReplyTo(), resp)

	case *nodecontrolpb.StopNodeRequest:
		if err := d.stopUnit(payload.GetNodeId(), true); err != nil {
			d.replyControl(payload.GetReplyTo(), &nodecontrolpb.StopNodeResponse{Ok: false, Error: err.Error()})
			return nil
		}
		d.replyControl(payload.GetReplyTo(), &nodecontrolpb.StopNodeResponse{Ok: true})

	case *nodecontrolpb.ListNodeStatusesRequest:
		d.replyControl(payload.GetReplyTo(), d.listStatuses())
	}
	return nil
}

func (d *Daemon) listStatuses() *nodecontrolpb.ListNodeStatusesResponse {
	now := d.now()
	d.mu.Lock()
	running := make(map[string]*nodeUnit, len(d.units))
	for alias, u := range d.units {
		running[alias] = u
	}
	health := make(map[string]nodeHealth, len(d.health))
	for alias, rs := range d.health {
		cp := *rs
		cp.timer = nil
		cp.stableTimer = nil
		health[alias] = cp
	}
	d.mu.Unlock()
	d.policyMu.Lock()
	policies := make(map[string]policyEntry, len(d.policy))
	for alias, entry := range d.policy {
		policies[alias] = *entry
	}
	d.policyMu.Unlock()

	aliases := make(map[string]struct{}, len(running)+len(health)+len(policies))
	for alias := range running {
		aliases[alias] = struct{}{}
	}
	for alias := range health {
		aliases[alias] = struct{}{}
	}
	for alias := range policies {
		aliases[alias] = struct{}{}
	}
	names := make([]string, 0, len(aliases))
	for alias := range aliases {
		names = append(names, alias)
	}
	sort.Strings(names)
	resp := &nodecontrolpb.ListNodeStatusesResponse{}
	for _, alias := range names {
		status := &nodecontrolpb.NodeStatus{
			NodeId:  alias,
			State:   nodeStateStopped,
			Restart: nodeRestartNever,
		}
		if entry, ok := policies[alias]; ok {
			status.AutoStart = entry.AutoStart
			rp := entry.restartPolicy()
			status.Restart = rp.Restart
			status.MaxRestarts = int32(rp.MaxRestarts)
		}
		if u := running[alias]; u != nil {
			status.Running = true
			status.NodeInstance = u.nodeInstance
			status.State = nodeStateRunning
		}
		if h, ok := health[alias]; ok {
			if h.state != "" {
				status.State = h.state
			}
			status.ConsecutiveFailures = uint32(h.failures)
			status.Restarts = uint32(h.restarts)
			if h.state == nodeStateBackoff && !h.nextRestart.IsZero() {
				if wait := h.nextRestart.Sub(now); wait > 0 {
					status.NextRestartInMs = wait.Milliseconds()
				}
			}
		}
		resp.Nodes = append(resp.Nodes, status)
	}
	return resp
}

func (d *Daemon) healthForLocked(alias string) *nodeHealth {
	rs := d.health[alias]
	if rs == nil {
		rs = &nodeHealth{state: nodeStateStopped}
		d.health[alias] = rs
	}
	return rs
}

func (d *Daemon) resetTimersLocked(rs *nodeHealth) {
	if rs.timer != nil {
		rs.timer.Stop()
		rs.timer = nil
	}
	if rs.stableTimer != nil {
		rs.stableTimer.Stop()
		rs.stableTimer = nil
	}
	rs.gen++
}

// startUnit launches a node process under the lifecycle lock.
func (d *Daemon) startUnit(ctx context.Context, configTOML string, manual bool, overrides nodeLaunchOverrides) (*nodeUnit, error) {
	d.opMu.Lock()
	defer d.opMu.Unlock()
	return d.startUnitOp(ctx, configTOML, manual, overrides)
}

func resolveExecutable(path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("node config requires executable")
	}
	if !strings.ContainsRune(path, os.PathSeparator) {
		found, err := exec.LookPath(path)
		if err != nil {
			return "", err
		}
		return found, nil
	}
	if !filepath.IsAbs(path) {
		abs, err := filepath.Abs(path)
		if err != nil {
			return "", err
		}
		path = abs
	}
	return filepath.Clean(path), nil
}

func sanitizeAlias(alias string) string {
	clean := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, alias)
	if clean == "" {
		return "node"
	}
	return clean
}

func (d *Daemon) unregisterNodeAlias(alias string, instance uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = d.tr.UnregisterNode(ctx, alias, instance)
}

// startUnitOp validates the node config, writes a launch config file, starts
// the node executable with Tower-issued identity/environment, and waits until
// the process registers its node_instance alias in Redis. The caller must hold
// opMu.
func (d *Daemon) startUnitOp(ctx context.Context, configTOML string, manual bool, overrides nodeLaunchOverrides) (*nodeUnit, error) {
	cfg, err := ParseConfigWithoutEnvironment(configTOML)
	if err != nil {
		return nil, err
	}
	if overrides.WorkDir != "" {
		cfg.WorkDir = overrides.WorkDir
	}
	if len(overrides.Env) > 0 {
		if cfg.Env == nil {
			cfg.Env = make(map[string]string, len(overrides.Env))
		}
		for k, v := range overrides.Env {
			cfg.Env[k] = v
		}
	}
	if overrides.User != "" {
		cfg.User = overrides.User
	}
	if overrides.Group != "" {
		cfg.Group = overrides.Group
	}
	if err := cfg.resolveEnvironment(); err != nil {
		return nil, err
	}
	if cfg.Group != "" && cfg.User == "" {
		return nil, fmt.Errorf("node %q: group requires user", cfg.NodeID)
	}
	cred, err := resolveCredential(cfg.User, cfg.Group)
	if err != nil {
		return nil, fmt.Errorf("node %q credentials: %w", cfg.NodeID, err)
	}
	if cred != nil && os.Geteuid() != 0 {
		return nil, fmt.Errorf("node %q requests user=%q group=%q but Tower effective uid is %d; root is required to drop privileges", cfg.NodeID, cfg.User, cfg.Group, os.Geteuid())
	}
	realm, err := transport.RedisRealmFromIdentity(cfg.RedisIdentity)
	if err != nil {
		return nil, err
	}
	if realm != d.realm {
		return nil, fmt.Errorf("node %q belongs to realm %016x, Tower realm is %016x", cfg.NodeID, realm, d.realm)
	}
	execPath, err := resolveExecutable(cfg.Executable)
	if err != nil {
		return nil, fmt.Errorf("node %q executable: %w", cfg.NodeID, err)
	}
	policy := d.policyFor(cfg.NodeID)

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, fmt.Errorf("tower is shutting down")
	}
	if _, exists := d.units[cfg.NodeID]; exists {
		d.mu.Unlock()
		return nil, fmt.Errorf("node %q is already running", cfg.NodeID)
	}
	d.mu.Unlock()

	configFile, err := os.CreateTemp("", "pneumo-node-"+sanitizeAlias(cfg.NodeID)+"-*.toml")
	if err != nil {
		return nil, fmt.Errorf("node %q config file: %w", cfg.NodeID, err)
	}
	configPath := configFile.Name()
	cleanupConfig := func() { _ = os.Remove(configPath) }
	if _, err := configFile.WriteString(configTOML); err != nil {
		_ = configFile.Close()
		cleanupConfig()
		return nil, err
	}
	if err := configFile.Close(); err != nil {
		cleanupConfig()
		return nil, err
	}
	if cred != nil {
		if err := os.Chown(configPath, int(cred.Uid), int(cred.Gid)); err != nil {
			cleanupConfig()
			return nil, fmt.Errorf("node %q chown config: %w", cfg.NodeID, err)
		}
		if err := os.Chmod(configPath, 0o600); err != nil {
			cleanupConfig()
			return nil, err
		}
	}

	nodeInstance := transport.RandomNodeInstanceID()
	env := effectiveEnv(cfg.Env)
	env["PNEUMO_NODE_CONFIG"] = configPath
	env["PNEUMO_NODE_ID"] = cfg.NodeID
	env["PNEUMO_NODE_INSTANCE"] = strconv.FormatUint(nodeInstance, 10)
	env["PNEUMO_REALM"] = strconv.FormatUint(d.realm, 10)
	env["PNEUMO_REDIS_URL"] = d.host.RedisURL
	env["PNEUMO_REDIS_IDENTITY"] = d.host.RedisIdentity

	cmd := exec.Command(execPath, cfg.Args...)
	cmd.Dir = cfg.WorkDir
	cmd.Env = envSlice(env)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	sysProcAttr := &syscall.SysProcAttr{Setpgid: true}
	if cred != nil {
		sysProcAttr.Credential = cred
	}
	cmd.SysProcAttr = sysProcAttr
	if err := cmd.Start(); err != nil {
		cleanupConfig()
		return nil, fmt.Errorf("start node %q executable %q: %w", cfg.NodeID, execPath, err)
	}
	u := &nodeUnit{
		alias:        cfg.NodeID,
		nodeInstance: nodeInstance,
		cmd:          cmd,
		configPath:   configPath,
		procDone:     make(chan struct{}),
		drainTimeout: cfg.DrainTimeout.Duration,
	}
	go func() {
		err := cmd.Wait()
		u.exitErr = err
		close(u.procDone)
	}()

	bootTimeout := cfg.BootTimeout.Duration
	if bootTimeout <= 0 {
		bootTimeout = 30 * time.Second
	}
	timer := time.NewTimer(bootTimeout)
	defer timer.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	ready := false
	for !ready {
		select {
		case <-u.procDone:
			d.unregisterNodeAlias(cfg.NodeID, nodeInstance)
			cleanupConfig()
			if u.exitErr != nil {
				return nil, fmt.Errorf("node %q exited during boot: %w", cfg.NodeID, u.exitErr)
			}
			return nil, fmt.Errorf("node %q exited during boot", cfg.NodeID)
		case <-timer.C:
			d.killProcess(u)
			d.unregisterNodeAlias(cfg.NodeID, nodeInstance)
			cleanupConfig()
			return nil, fmt.Errorf("node %q did not register in Redis within %s", cfg.NodeID, bootTimeout)
		case <-ticker.C:
			listCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			nodes, err := d.tr.ListNodes(listCtx)
			cancel()
			if err == nil && nodes[cfg.NodeID] == nodeInstance {
				ready = true
			}
		}
	}

	d.mu.Lock()
	d.units[cfg.NodeID] = u
	rs := d.healthForLocked(cfg.NodeID)
	d.resetTimersLocked(rs)
	rs.state = nodeStateRunning
	rs.nextRestart = time.Time{}
	if manual {
		rs.failures = 0
	}
	if policy != nil {
		rp := policy.restartPolicy()
		if rp.Restart != nodeRestartNever && rp.Window > 0 {
			gen := rs.gen
			window := rp.Window
			rs.stableTimer = time.AfterFunc(window, func() { d.onStableTimer(cfg.NodeID, u, gen) })
		}
	}
	d.mu.Unlock()
	go d.watchUnit(u)
	d.log.Info("node process launched by tower", "node_id", cfg.NodeID, "node_instance_id", nodeInstance, "pid", cmd.Process.Pid, "user", cfg.User, "group", cfg.Group)
	return u, nil
}

func (d *Daemon) signalProcess(u *nodeUnit, sig syscall.Signal) {
	if u.cmd == nil || u.cmd.Process == nil {
		return
	}
	_ = syscall.Kill(-u.cmd.Process.Pid, sig)
}

func (d *Daemon) killProcess(u *nodeUnit) {
	d.signalProcess(u, syscall.SIGKILL)
	select {
	case <-u.procDone:
	case <-time.After(2 * time.Second):
	}
}

func (d *Daemon) terminateProcess(u *nodeUnit) {
	if u.cmd != nil && u.cmd.Process != nil {
		d.signalProcess(u, syscall.SIGTERM)
		wait := u.drainTimeout
		if wait <= 0 {
			wait = 5 * time.Second
		}
		timer := time.NewTimer(wait)
		select {
		case <-u.procDone:
			timer.Stop()
		case <-timer.C:
			d.signalProcess(u, syscall.SIGKILL)
			<-u.procDone
		}
	}
	if u.configPath != "" {
		_ = os.Remove(u.configPath)
	}
}

func (d *Daemon) watchUnit(u *nodeUnit) {
	<-u.procDone
	d.handleUnitExit(u, u.exitErr)
}

func (d *Daemon) onStableTimer(alias string, u *nodeUnit, gen uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.units[alias] != u {
		return
	}
	rs := d.health[alias]
	if rs == nil || rs.gen != gen || rs.state != nodeStateRunning {
		return
	}
	rs.stableTimer = nil
	rs.failures = 0
	d.log.Info("node stable; failure counter reset", "node_id", alias)
}

func (d *Daemon) handleUnitExit(u *nodeUnit, exitErr error) {
	d.opMu.Lock()
	defer d.opMu.Unlock()

	d.mu.Lock()
	if d.closed || d.units[u.alias] != u {
		d.mu.Unlock()
		return
	}
	delete(d.units, u.alias)
	rs := d.healthForLocked(u.alias)
	d.resetTimersLocked(rs)
	rs.state = nodeStateFailed
	d.mu.Unlock()

	d.unregisterNodeAlias(u.alias, u.nodeInstance)
	if u.configPath != "" {
		_ = os.Remove(u.configPath)
	}
	reason := "process exited cleanly"
	if exitErr != nil {
		reason = "process exited: " + exitErr.Error()
	}
	d.log.Error("node process exited", "node_id", u.alias, "node_instance_id", u.nodeInstance, "reason", reason, "pid", cmdPID(u))

	policy := d.policyFor(u.alias)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return
	}
	rs = d.healthForLocked(u.alias)
	if policy == nil {
		rs.state = nodeStateFailed
		return
	}
	d.scheduleFailureLocked(u.alias, policy, rs, reason, exitErr != nil)
}

func cmdPID(u *nodeUnit) int {
	if u.cmd == nil || u.cmd.Process == nil {
		return 0
	}
	return u.cmd.Process.Pid
}

func (d *Daemon) scheduleFailureLocked(alias string, policy *policyEntry, rs *nodeHealth, reason string, failed bool) {
	rp := policy.restartPolicy()
	if rp.Restart == nodeRestartNever || (rp.Restart == nodeRestartOnFailure && !failed) {
		if failed {
			rs.state = nodeStateFailed
		} else {
			rs.state = nodeStateStopped
		}
		rs.nextRestart = time.Time{}
		return
	}
	rs.failures++
	if rs.failures > rp.MaxRestarts {
		rs.state = nodeStateCrashLoop
		rs.nextRestart = time.Time{}
		d.log.Error("node restart limit reached; entering crash_loop",
			"node_id", alias, "failures", rs.failures, "max_restarts", rp.MaxRestarts, "reason", reason)
		return
	}
	delay := nodeBackoffDelay(rp.Backoff, rp.MaxBackoff, rs.failures)
	d.resetTimersLocked(rs)
	rs.state = nodeStateBackoff
	rs.nextRestart = d.now().Add(delay)
	gen := rs.gen
	rs.timer = time.AfterFunc(delay, func() { d.onRestartTimer(alias, gen) })
	d.log.Warn("node restart scheduled",
		"node_id", alias, "failures", rs.failures, "delay", delay, "reason", reason)
}

func nodeBackoffDelay(base, max time.Duration, failures int) time.Duration {
	if base <= 0 {
		base = defaultNodeBackoff
	}
	if max <= 0 {
		max = defaultNodeMaxBackoff
	}
	if max < base {
		max = base
	}
	delay := base
	for i := 1; i < failures; i++ {
		if delay >= max/2 {
			return max
		}
		delay *= 2
	}
	if delay > max {
		return max
	}
	return delay
}

func (d *Daemon) onRestartTimer(alias string, gen uint64) {
	d.opMu.Lock()
	defer d.opMu.Unlock()

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	rs := d.health[alias]
	if rs == nil || rs.gen != gen || rs.state != nodeStateBackoff {
		d.mu.Unlock()
		return
	}
	rs.timer = nil
	d.mu.Unlock()

	policy := d.policyFor(alias)
	if policy == nil {
		d.mu.Lock()
		if rs := d.health[alias]; rs != nil && rs.gen == gen {
			rs.state = nodeStateStopped
		}
		d.mu.Unlock()
		return
	}
	_, err := d.startUnitOp(context.Background(), policy.ConfigTOML, false, policy.launchOverrides())
	if err != nil {
		d.log.Error("node restart failed", "node_id", alias, "err", err)
		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return
		}
		rs := d.health[alias]
		if rs == nil || rs.gen != gen {
			d.mu.Unlock()
			return
		}
		d.scheduleFailureLocked(alias, policy, rs, "restart: "+err.Error(), true)
		d.mu.Unlock()
		return
	}
	d.mu.Lock()
	if rs := d.health[alias]; rs != nil && rs.state == nodeStateRunning {
		rs.restarts++
	}
	d.mu.Unlock()
}

// stopUnit stops a running node process or cancels a pending backoff restart.
func (d *Daemon) stopUnit(alias string, strict bool) error {
	d.opMu.Lock()
	defer d.opMu.Unlock()
	return d.stopUnitOp(alias, strict)
}

func (d *Daemon) stopUnitOp(alias string, strict bool) error {
	d.mu.Lock()
	u := d.units[alias]
	if u != nil {
		delete(d.units, alias)
	}
	rs := d.health[alias]
	pending := rs != nil && (rs.timer != nil || rs.state == nodeStateBackoff || rs.state == nodeStateCrashLoop)
	if rs != nil {
		d.resetTimersLocked(rs)
		rs.state = nodeStateStopped
		rs.failures = 0
		rs.nextRestart = time.Time{}
	}
	d.mu.Unlock()
	if u != nil {
		d.terminateProcess(u)
		d.unregisterNodeAlias(u.alias, u.nodeInstance)
		d.log.Info("node process stopped by tower", "node_id", alias, "pid", cmdPID(u))
		return nil
	}
	if pending {
		d.log.Info("node stopped; pending restart canceled", "node_id", alias)
		return nil
	}
	if strict {
		return fmt.Errorf("node %q is not running", alias)
	}
	return nil
}

// ---- Persistent policy ------------------------------------------------------

func (d *Daemon) loadPolicy() {
	if d.host.PolicyFile == "" {
		return
	}
	raw, err := os.ReadFile(d.host.PolicyFile)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		d.log.Error("read policy file failed", "path", d.host.PolicyFile, "err", err)
		return
	}
	var entries []*policyEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		d.log.Error("invalid policy file", "path", d.host.PolicyFile, "err", err)
		return
	}
	d.policyMu.Lock()
	for _, entry := range entries {
		if entry == nil || entry.NodeID == "" {
			continue
		}
		if err := entry.normalize(); err != nil {
			d.log.Error("invalid policy entry", "node_id", entry.NodeID, "err", err)
			continue
		}
		d.policy[entry.NodeID] = entry
	}
	d.policyMu.Unlock()
}

func (d *Daemon) savePolicyLocked() error {
	if d.host.PolicyFile == "" {
		return nil
	}
	entries := make([]*policyEntry, 0, len(d.policy))
	for _, entry := range d.policy {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].NodeID < entries[j].NodeID })
	raw, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return err
	}
	tmp := d.host.PolicyFile + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, d.host.PolicyFile)
}

func (d *Daemon) policyFor(nodeID string) *policyEntry {
	d.policyMu.Lock()
	defer d.policyMu.Unlock()
	return d.policy[nodeID].clone()
}

func (d *Daemon) enablePolicy(req *nodecontrolpb.EnableNodeRequest) (*nodecontrolpb.PolicyResponse, error) {
	var cfg *Config
	if req.GetConfigToml() != "" {
		var err error
		cfg, err = ParseConfigWithoutEnvironment(req.GetConfigToml())
		if err != nil {
			return nil, err
		}
		if req.GetNodeId() != "" && req.GetNodeId() != cfg.NodeID {
			return nil, fmt.Errorf("node_id %q does not match config node_id %q", req.GetNodeId(), cfg.NodeID)
		}
		realm, err := transport.RedisRealmFromIdentity(cfg.RedisIdentity)
		if err != nil {
			return nil, err
		}
		if realm != d.realm {
			return nil, fmt.Errorf("node %q belongs to another realm", cfg.NodeID)
		}
	}

	d.policyMu.Lock()
	nodeID := req.GetNodeId()
	if cfg != nil {
		nodeID = cfg.NodeID
	}
	if nodeID == "" {
		d.policyMu.Unlock()
		return nil, fmt.Errorf("node_id or config_toml is required")
	}
	old := d.policy[nodeID].clone()
	var entry *policyEntry
	if cfg != nil {
		entry = defaultPolicyEntry(nodeID, req.GetConfigToml(), true)
	} else {
		existing, ok := d.policy[nodeID]
		if !ok {
			d.policyMu.Unlock()
			return nil, fmt.Errorf("node %q has no stored config; pass config_toml", nodeID)
		}
		entry = existing.clone()
		entry.AutoStart = true
	}
	if req.GetRestart() != "" {
		entry.Restart = req.GetRestart()
	}
	if req.GetMaxRestarts() != 0 {
		entry.MaxRestarts = int(req.GetMaxRestarts())
	}
	if req.GetWindowMs() != 0 {
		entry.WindowMS = req.GetWindowMs()
	}
	if req.GetBackoffMs() != 0 {
		entry.BackoffMS = req.GetBackoffMs()
	}
	if req.GetMaxBackoffMs() != 0 {
		entry.MaxBackoffMS = req.GetMaxBackoffMs()
	}
	if req.GetWorkDir() != "" {
		entry.WorkDir = req.GetWorkDir()
	}
	if len(req.GetEnv()) > 0 {
		if entry.Env == nil {
			entry.Env = make(map[string]string, len(req.GetEnv()))
		}
		for k, v := range req.GetEnv() {
			entry.Env[k] = v
		}
	}
	if req.GetUser() != "" {
		entry.User = req.GetUser()
	}
	if req.GetGroup() != "" {
		entry.Group = req.GetGroup()
	}
	if err := entry.normalize(); err != nil {
		d.policyMu.Unlock()
		return nil, err
	}
	d.policy[nodeID] = entry
	if err := d.savePolicyLocked(); err != nil {
		if old != nil {
			d.policy[nodeID] = old
		} else {
			delete(d.policy, nodeID)
		}
		d.policyMu.Unlock()
		return nil, err
	}
	cfgTOML := entry.ConfigTOML
	overrides := entry.launchOverrides()
	d.policyMu.Unlock()

	resp := &nodecontrolpb.PolicyResponse{Ok: true, NodeId: nodeID, Enabled: true}
	if req.GetStartNow() {
		d.mu.Lock()
		_, running := d.units[nodeID]
		d.mu.Unlock()
		if !running {
			if _, err := d.startUnit(context.Background(), cfgTOML, true, overrides); err != nil {
				resp.Ok = false
				resp.Error = "policy enabled, but start failed: " + err.Error()
			}
		}
	}
	return resp, nil
}

func (d *Daemon) disablePolicy(req *nodecontrolpb.DisableNodeRequest) (*nodecontrolpb.PolicyResponse, error) {
	nodeID := req.GetNodeId()
	d.policyMu.Lock()
	existing, ok := d.policy[nodeID]
	if !ok {
		d.policyMu.Unlock()
		return nil, fmt.Errorf("node %q has no policy entry", nodeID)
	}
	old := existing.clone()
	existing.AutoStart = false
	if err := d.savePolicyLocked(); err != nil {
		d.policy[nodeID] = old
		d.policyMu.Unlock()
		return nil, err
	}
	d.policyMu.Unlock()

	resp := &nodecontrolpb.PolicyResponse{Ok: true, NodeId: nodeID, Enabled: false}
	if req.GetStopNow() {
		if err := d.stopUnit(nodeID, false); err != nil {
			resp.Ok = false
			resp.Error = "policy disabled, but stop failed: " + err.Error()
		}
	}
	return resp, nil
}
