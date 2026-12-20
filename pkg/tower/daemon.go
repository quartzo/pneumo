package tower

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/BurntSushi/toml"
	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	nodecontrolpb "pneumo/pkg/pb/nodecontrol"
	"pneumo/pkg/registry"
	"pneumo/pkg/transport"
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
	Config    string `toml:"config"`
	AutoStart bool   `toml:"auto_start"`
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
	host      *HostConfig
	realm     uint64
	log       *slog.Logger
	factories map[string]actor.Factory
	now       func() time.Time

	tr  *transport.Redis
	rt  *actor.Runtime
	dir *directoryActor

	controllerMailbox *actor.Mailbox
	controllerCancel  context.CancelFunc
	controllerDone    chan struct{}

	mu    sync.Mutex
	units map[string]*nodeUnit

	policyMu sync.Mutex
	policy   map[string]*policyEntry

	readyOnce sync.Once
	ready     chan struct{}
}

type policyEntry struct {
	NodeID     string `json:"node_id"`
	ConfigTOML string `json:"config_toml"`
	AutoStart  bool   `json:"auto_start"`
}

type nodeUnit struct {
	alias        string
	nodeInstance uint64
	tower        *Tower
	registry     *registry.Service
	tr           *transport.Redis
	metricsSrv   *http.Server
	metricsLn    net.Listener
	cancel       context.CancelFunc
}

func NewDaemon(host *HostConfig, factories map[string]actor.Factory, logger *slog.Logger) (*Daemon, error) {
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
		host:      host,
		realm:     realm,
		log:       logger,
		factories: factories,
		now:       time.Now,
		tr:        tr,
		units:     make(map[string]*nodeUnit),
		policy:    make(map[string]*policyEntry),
		ready:     make(chan struct{}),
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
		Reply:     d.rt.SendReply,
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
		cfg, err := ParseConfig(string(raw))
		if err != nil {
			d.log.Error("host policy: invalid node config", "config", policy.Config, "err", err)
			continue
		}
		d.policyMu.Lock()
		if existing, exists := d.policy[cfg.NodeID]; exists {
			// Static host policy is the authoritative unit definition; the
			// policy sidecar only overrides its enabled/auto_start state.
			existing.ConfigTOML = string(raw)
		} else {
			d.policy[cfg.NodeID] = &policyEntry{NodeID: cfg.NodeID, ConfigTOML: string(raw), AutoStart: policy.AutoStart}
		}
		d.policyMu.Unlock()
	}
	d.policyMu.Lock()
	autoStart := make([]*policyEntry, 0, len(d.policy))
	for _, entry := range d.policy {
		if entry.AutoStart {
			cp := *entry
			autoStart = append(autoStart, &cp)
		}
	}
	d.policyMu.Unlock()
	for _, entry := range autoStart {
		if _, err := d.startUnit(runCtx, entry.ConfigTOML); err != nil {
			d.log.Error("host policy: auto-start failed", "node_id", entry.NodeID, "err", err)
		}
	}
	d.readyOnce.Do(func() { close(d.ready) })

	<-ctx.Done()
	d.shutdown(runCtx)
	return nil
}

func (d *Daemon) shutdown(runCtx context.Context) {
	d.mu.Lock()
	aliases := make([]string, 0, len(d.units))
	for alias := range d.units {
		aliases = append(aliases, alias)
	}
	d.mu.Unlock()
	sort.Strings(aliases)
	for _, alias := range aliases {
		if err := d.stopUnit(alias); err != nil {
			d.log.Error("stop node failed", "node_id", alias, "err", err)
		}
	}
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

func (d *Daemon) handleControl(_ context.Context, msg *actor.Message) (proto.Message, error) {
	switch payload := msg.Payload.(type) {
	case *nodecontrolpb.StartNodeRequest:
		configTOML := payload.GetConfigToml()
		if configTOML == "" {
			entry := d.policyFor(payload.GetNodeId())
			if entry == nil {
				return &nodecontrolpb.StartNodeResponse{Ok: false, Error: fmt.Sprintf("node %q is not configured", payload.GetNodeId())}, nil
			}
			configTOML = entry.ConfigTOML
		}
		unit, err := d.startUnit(context.Background(), configTOML)
		if err != nil {
			return &nodecontrolpb.StartNodeResponse{Ok: false, Error: err.Error()}, nil
		}
		return &nodecontrolpb.StartNodeResponse{Ok: true, NodeId: unit.alias, NodeInstance: unit.nodeInstance}, nil

	case *nodecontrolpb.EnableNodeRequest:
		resp, err := d.enablePolicy(payload)
		if err != nil {
			return &nodecontrolpb.PolicyResponse{Ok: false, NodeId: payload.GetNodeId(), Error: err.Error()}, nil
		}
		return resp, nil

	case *nodecontrolpb.DisableNodeRequest:
		resp, err := d.disablePolicy(payload)
		if err != nil {
			return &nodecontrolpb.PolicyResponse{Ok: false, NodeId: payload.GetNodeId(), Error: err.Error()}, nil
		}
		return resp, nil

	case *nodecontrolpb.StopNodeRequest:
		if err := d.stopUnit(payload.GetNodeId()); err != nil {
			return &nodecontrolpb.StopNodeResponse{Ok: false, Error: err.Error()}, nil
		}
		return &nodecontrolpb.StopNodeResponse{Ok: true}, nil

	case *nodecontrolpb.ListNodeStatusesRequest:
		d.mu.Lock()
		running := make(map[string]*nodeUnit, len(d.units))
		for alias, u := range d.units {
			running[alias] = u
		}
		d.mu.Unlock()
		d.policyMu.Lock()
		statuses := make(map[string]*nodecontrolpb.NodeStatus, len(running)+len(d.policy))
		for alias, entry := range d.policy {
			statuses[alias] = &nodecontrolpb.NodeStatus{
				NodeId:    alias,
				AutoStart: entry.AutoStart,
			}
		}
		for alias, u := range running {
			status := statuses[alias]
			if status == nil {
				status = &nodecontrolpb.NodeStatus{NodeId: alias}
				statuses[alias] = status
			}
			status.NodeInstance = u.nodeInstance
			status.Running = true
		}
		d.policyMu.Unlock()
		aliases := make([]string, 0, len(statuses))
		for alias := range statuses {
			aliases = append(aliases, alias)
		}
		sort.Strings(aliases)
		resp := &nodecontrolpb.ListNodeStatusesResponse{}
		for _, alias := range aliases {
			resp.Nodes = append(resp.Nodes, statuses[alias])
		}
		return resp, nil
	}
	return nil, nil
}

// startUnit parses the node TOML, enforces the daemon realm, allocates a fresh
// node_instance_id, and starts the node runtime in-process. The node cannot
// choose its instance identity or bypass this launcher.
func (d *Daemon) startUnit(ctx context.Context, configTOML string) (*nodeUnit, error) {
	cfg, err := ParseConfig(configTOML)
	if err != nil {
		return nil, err
	}
	realm, err := transport.RedisRealmFromIdentity(cfg.RedisIdentity)
	if err != nil {
		return nil, err
	}
	if realm != d.realm {
		return nil, fmt.Errorf("node %q belongs to realm %016x, Tower realm is %016x", cfg.NodeID, realm, d.realm)
	}
	// The Tower host owns the realm endpoint: a node cannot redirect itself to
	// another Redis or choose another advertised identity.
	cfg.RedisURL = d.host.RedisURL
	cfg.RedisIdentity = d.host.RedisIdentity

	d.mu.Lock()
	defer d.mu.Unlock()
	if _, exists := d.units[cfg.NodeID]; exists {
		return nil, fmt.Errorf("node %q is already running", cfg.NodeID)
	}

	nodeInstance := transport.RandomNodeInstanceID()
	unitCtx, cancelUnit := context.WithCancel(context.Background())
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL:          cfg.RedisURL,
		Identity:     cfg.RedisIdentity,
		Realm:        realm,
		NodeInstance: nodeInstance,
		NodeAlias:    cfg.NodeID,
		Peers:        cfg.PeerURLs(),
		Seeds:        cfg.DiscoverySeeds,
		Logger:       d.log,
	})
	if err != nil {
		cancelUnit()
		return nil, err
	}
	if err := tr.Start(unitCtx); err != nil {
		cancelUnit()
		return nil, err
	}

	metrics := observability.NewMetrics(cfg.NodeID)
	ln, err := net.Listen("tcp", cfg.MetricsAddr)
	if err != nil {
		_ = tr.Close()
		cancelUnit()
		return nil, fmt.Errorf("metrics listen %s: %w", cfg.MetricsAddr, err)
	}
	metricsSrv := &http.Server{Handler: metrics.Handler()}
	go func() {
		if err := metricsSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			d.log.Error("metrics server stopped", "node_id", cfg.NodeID, "err", err)
		}
	}()

	rt := actor.NewRuntime(realm, nodeInstance, cfg.NodeID, tr, metrics)
	reg := registry.NewService(rt)
	rt.SetNameRegistry(reg)
	tw, err := New(Options{
		Config:           cfg,
		Runtime:          rt,
		Metrics:          metrics,
		Bus:              observability.NewEventBus(),
		Factories:        d.factories,
		Logger:           d.log,
		DisableDirectory: true,
	})
	if err == nil {
		err = tw.Boot(unitCtx)
	}
	if err != nil {
		if tw != nil {
			tw.Shutdown()
		}
		reg.Close()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
		_ = metricsSrv.Shutdown(ctx2)
		cancel2()
		_ = tr.Close()
		cancelUnit()
		return nil, err
	}
	u := &nodeUnit{
		alias:        cfg.NodeID,
		nodeInstance: nodeInstance,
		tower:        tw,
		registry:     reg,
		tr:           tr,
		metricsSrv:   metricsSrv,
		metricsLn:    ln,
		cancel:       cancelUnit,
	}
	d.units[cfg.NodeID] = u
	d.log.Info("node launched by tower", "node_id", cfg.NodeID, "node_instance_id", nodeInstance)
	return u, nil
}

func (d *Daemon) stopUnit(alias string) error {
	d.mu.Lock()
	u, ok := d.units[alias]
	if ok {
		delete(d.units, alias)
	}
	d.mu.Unlock()
	if !ok {
		return fmt.Errorf("node %q is not running", alias)
	}
	u.tower.Shutdown()
	u.registry.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = u.metricsSrv.Shutdown(ctx)
	cancel()
	_ = u.metricsLn.Close()
	_ = u.tr.Close()
	u.cancel()
	d.log.Info("node stopped by tower", "node_id", alias)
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
		if entry != nil && entry.NodeID != "" {
			d.policy[entry.NodeID] = entry
		}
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
	if entry, ok := d.policy[nodeID]; ok {
		cp := *entry
		return &cp
	}
	return nil
}

func (d *Daemon) enablePolicy(req *nodecontrolpb.EnableNodeRequest) (*nodecontrolpb.PolicyResponse, error) {
	d.policyMu.Lock()
	nodeID := req.GetNodeId()
	var entry *policyEntry
	if req.GetConfigToml() != "" {
		cfg, err := ParseConfig(req.GetConfigToml())
		if err != nil {
			d.policyMu.Unlock()
			return nil, err
		}
		if nodeID != "" && nodeID != cfg.NodeID {
			d.policyMu.Unlock()
			return nil, fmt.Errorf("node_id %q does not match config node_id %q", nodeID, cfg.NodeID)
		}
		realm, err := transport.RedisRealmFromIdentity(cfg.RedisIdentity)
		if err != nil {
			d.policyMu.Unlock()
			return nil, err
		}
		if realm != d.realm {
			d.policyMu.Unlock()
			return nil, fmt.Errorf("node %q belongs to another realm", cfg.NodeID)
		}
		nodeID = cfg.NodeID
		entry = &policyEntry{NodeID: nodeID, ConfigTOML: req.GetConfigToml(), AutoStart: true}
		d.policy[nodeID] = entry
	} else {
		existing, ok := d.policy[nodeID]
		if !ok {
			d.policyMu.Unlock()
			return nil, fmt.Errorf("node %q has no stored config; pass config_toml", nodeID)
		}
		existing.AutoStart = true
		entry = existing
	}
	if err := d.savePolicyLocked(); err != nil {
		d.policyMu.Unlock()
		return nil, err
	}
	cfgTOML := entry.ConfigTOML
	d.policyMu.Unlock()

	resp := &nodecontrolpb.PolicyResponse{Ok: true, NodeId: nodeID, Enabled: true}
	if req.GetStartNow() {
		d.mu.Lock()
		_, running := d.units[nodeID]
		d.mu.Unlock()
		if !running {
			if _, err := d.startUnit(context.Background(), cfgTOML); err != nil {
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
	entry, ok := d.policy[nodeID]
	if !ok {
		d.policyMu.Unlock()
		return nil, fmt.Errorf("node %q has no policy entry", nodeID)
	}
	entry.AutoStart = false
	if err := d.savePolicyLocked(); err != nil {
		d.policyMu.Unlock()
		return nil, err
	}
	d.policyMu.Unlock()

	resp := &nodecontrolpb.PolicyResponse{Ok: true, NodeId: nodeID, Enabled: false}
	if req.GetStopNow() {
		d.mu.Lock()
		_, running := d.units[nodeID]
		d.mu.Unlock()
		if running {
			if err := d.stopUnit(nodeID); err != nil {
				resp.Ok = false
				resp.Error = "policy disabled, but stop failed: " + err.Error()
			}
		}
	}
	return resp, nil
}
