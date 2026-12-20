// Package tower implements the node manager, the Tower control actor and the
// gateway for external observer actors. Supervision itself lives in
// pkg/supervisor: this package starts the root supervisor and does not decide
// restarts.
package tower

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	towerpb "pneumo/pkg/pb/tower"
	"pneumo/pkg/supervisor"
	"pneumo/pkg/transport"
)

type Options struct {
	Config    *Config
	Runtime   *actor.Runtime
	Metrics   actor.Metrics
	Bus       *observability.EventBus
	Factories map[string]actor.Factory
	Logger    *slog.Logger
	Now       func() time.Time
}

type Tower struct {
	cfg       *Config
	rt        *actor.Runtime
	metrics   actor.Metrics
	bus       *observability.EventBus
	factories map[string]actor.Factory
	logger    *slog.Logger
	now       func() time.Time
	store     *supervisor.ViewStore
	rootSpec  *supervisor.Spec

	bootMu  sync.Mutex
	booted  bool
	root    *supervisor.Handle
	closing sync.Once

	// System actor that serves GetTree and forwards lifecycle events.
	apiID       actor.ActorID
	apiMailbox  *actor.Mailbox
	apiCancel   context.CancelFunc
	apiDone     chan struct{}
	apiStopOnce sync.Once
	watchers    map[actor.ActorRef]struct{} // owned by the Tower actor loop
}

func New(opts Options) (*Tower, error) {
	cfg := opts.Config
	if cfg == nil {
		return nil, fmt.Errorf("tower: config is required")
	}
	if opts.Runtime == nil {
		return nil, fmt.Errorf("tower: runtime is required")
	}
	if !opts.Runtime.HasNameRegistry() {
		return nil, fmt.Errorf("tower: runtime has no name registry")
	}
	bus := opts.Bus
	if bus == nil {
		bus = observability.NewEventBus()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	metrics := opts.Metrics
	if metrics == nil {
		metrics = actor.NoopMetrics{}
	}

	root, err := buildSupervisorTree(cfg, opts.Runtime, opts.Factories)
	if err != nil {
		return nil, err
	}

	t := &Tower{
		cfg:       cfg,
		rt:        opts.Runtime,
		metrics:   metrics,
		bus:       bus,
		factories: opts.Factories,
		logger:    logger,
		now:       now,
		store:     supervisor.NewViewStore(),
		rootSpec:  root,
	}
	t.startAPIActor()
	return t, nil
}

// buildSupervisorTree converts the declarative TOML hierarchy into immutable
// supervisor specs. Supervisors own their children; the node manager only
// starts the root.
func buildSupervisorTree(cfg *Config, rt *actor.Runtime, factories map[string]actor.Factory) (*supervisor.Spec, error) {
	supSpecs := make(map[string]*supervisor.Spec, len(cfg.Supervisors))
	supCfgs := make(map[string]SupervisorConfig, len(cfg.Supervisors))
	for _, sc := range cfg.Supervisors {
		supCfgs[sc.ID] = sc
		supSpecs[sc.ID] = &supervisor.Spec{
			ID:          sc.ID,
			Strategy:    sc.Strategy,
			MaxRestarts: sc.RestartLimit(),
			Window:      sc.Window.Duration,
		}
	}

	decls := make(map[string]ActorConfig, len(cfg.Actors))
	for _, a := range cfg.Actors {
		decls[a.ID] = a
	}
	for _, decl := range cfg.Actors {
		if decl.Node != cfg.NodeID {
			continue // remote declaration: only used for dependency targets
		}
		factory, ok := factories[decl.Type]
		if !ok {
			return nil, fmt.Errorf("tower: no factory registered for actor type %q (actor %q)", decl.Type, decl.ID)
		}
		parent, ok := supSpecs[decl.Supervisor]
		if !ok {
			return nil, fmt.Errorf("tower: actor %q references unknown supervisor %q", decl.ID, decl.Supervisor)
		}
		deps := make(map[string][]actor.Target, len(decl.DependsOn))
		var depNames []string
		for _, depName := range decl.DependsOn {
			depDecl := decls[depName]
			for _, name := range depDecl.InstanceIDs() {
				depNames = append(depNames, name)
				deps[depName] = append(deps[depName], rt.NameTarget(name))
			}
		}
		for i, name := range decl.InstanceIDs() {
			parent.Children = append(parent.Children, &supervisor.ChildSpec{
				Name:  name,
				Order: decl.Order,
				Actor: &supervisor.ActorSpec{
					Name:     name,
					Type:     decl.Type,
					Index:    i,
					Params:   decl.Params,
					DepNames: append([]string(nil), depNames...),
					Deps:     deps,
					Factory:  factory,
				},
			})
		}
	}

	var root *supervisor.Spec
	for _, sc := range cfg.Supervisors {
		spec := supSpecs[sc.ID]
		if sc.Parent == "" {
			root = spec
			continue
		}
		parent := supSpecs[sc.Parent]
		parent.Children = append(parent.Children, &supervisor.ChildSpec{
			Name:       sc.ID,
			Order:      sc.Order,
			Supervisor: spec,
		})
	}
	if root == nil {
		// A node with no actors and no supervisors is allowed; use a synthetic
		// empty one-shot root so Boot/Shutdown have a uniform handle.
		root = &supervisor.Spec{ID: cfg.NodeID + "-root", Strategy: supervisor.StrategyOneForOne, MaxRestarts: 0, Window: time.Second}
	}
	sortChildren(root)
	return root, nil
}

func sortChildren(spec *supervisor.Spec) {
	sort.Slice(spec.Children, func(i, j int) bool {
		if spec.Children[i].Order != spec.Children[j].Order {
			return spec.Children[i].Order < spec.Children[j].Order
		}
		return spec.Children[i].Name < spec.Children[j].Name
	})
	for _, child := range spec.Children {
		if child.Supervisor != nil {
			sortChildren(child.Supervisor)
		}
	}
}

// Bus returns the Tower event bus, primarily for tests and embedded callers.
func (t *Tower) Bus() *observability.EventBus { return t.bus }

// Boot starts the root supervisor. The root starts its children (and nested
// supervisors) in order; all restart decisions happen inside supervisor
// actors, not here.
func (t *Tower) Boot(ctx context.Context) error {
	t.bootMu.Lock()
	defer t.bootMu.Unlock()
	if t.booted {
		return fmt.Errorf("tower: already booted")
	}

	bootCtx, cancelBoot := context.WithTimeout(ctx, t.cfg.BootTimeout.Duration)
	defer cancelBoot()
	root, err := supervisor.Spawn(t.rootSpec, supervisor.Options{
		Runtime:      t.rt,
		Metrics:      t.metrics,
		Logger:       t.logger,
		Store:        t.store,
		BootTimeout:  t.cfg.BootTimeout.Duration,
		DrainTimeout: t.cfg.DrainTimeout.Duration,
		Now:          t.now,
		OnActorStarted: func(v supervisor.ActorView) {
			t.publish(&towerpb.TowerEvent{Event: &towerpb.TowerEvent_ActorStarted{
				ActorStarted: &towerpb.ActorStarted{
					ActorId:   uint64(v.ActorID),
					ActorName: v.ActorName,
					ActorType: v.ActorType,
					NodeId:    v.NodeID,
					Epoch:     v.Epoch,
				},
			}})
		},
		OnActorDown: func(v supervisor.ActorView, reason string) {
			t.publish(&towerpb.TowerEvent{Event: &towerpb.TowerEvent_ActorDown{
				ActorDown: &towerpb.ActorDownEvent{
					ActorId:   uint64(v.ActorID),
					ActorName: v.ActorName,
					ActorType: v.ActorType,
					NodeId:    v.NodeID,
					Epoch:     v.Epoch,
					Reason:    reason,
				},
			}})
		},
	})
	if err != nil {
		return fmt.Errorf("tower: spawn root supervisor: %w", err)
	}
	if err := root.Start(bootCtx); err != nil {
		_ = root.Stop(context.Background())
		return fmt.Errorf("tower: start root supervisor: %w", err)
	}
	t.root = root
	t.booted = true

	t.publish(&towerpb.TowerEvent{Event: &towerpb.TowerEvent_TransportMode{
		TransportMode: &towerpb.TransportMode{NodeId: t.cfg.NodeID, Mode: transport.ModeInMemory},
	}})
	if len(t.cfg.Peers) > 0 {
		t.publish(&towerpb.TowerEvent{Event: &towerpb.TowerEvent_TransportMode{
			TransportMode: &towerpb.TransportMode{NodeId: t.cfg.NodeID, Mode: transport.ModeQUIC},
		}})
	}
	return nil
}

func (t *Tower) publish(ev *towerpb.TowerEvent) {
	t.bus.Publish(ev)
	t.enqueueTowerEvent(ev)
}

// Shutdown asks the root supervisor to stop its subtree in reverse order,
// then stops the Tower control actor. It is idempotent.
func (t *Tower) Shutdown() {
	t.closing.Do(func() {
		t.bootMu.Lock()
		root := t.root
		t.root = nil
		t.booted = false
		t.bootMu.Unlock()
		if root != nil {
			_ = root.Stop(context.Background())
		}
		t.stopAPIActor()
		t.bus.Close()
	})
}

// ActorSnapshot is one live or crashed local actor as shown by tree.
type ActorSnapshot struct {
	ActorID      actor.ActorID
	ActorName    string
	ActorType    string
	NodeID       string
	Epoch        uint64
	State        string
	MailboxDepth uint64
	Restarts     uint64
	SupervisorID string
}

// Snapshot reads the observability view published by supervisor actors. It is
// not used for supervision decisions.
func (t *Tower) Snapshot() []ActorSnapshot {
	views := t.store.Actors()
	out := make([]ActorSnapshot, 0, len(views))
	for _, v := range views {
		out = append(out, ActorSnapshot{
			ActorID:      v.ActorID,
			ActorName:    v.ActorName,
			ActorType:    v.ActorType,
			NodeID:       v.NodeID,
			Epoch:        v.Epoch,
			State:        string(v.State),
			MailboxDepth: v.MailboxDepth,
			Restarts:     v.Restarts,
			SupervisorID: v.SupervisorID,
		})
	}
	return out
}

// treeResponse builds the Tower snapshot sent over the Tower QUIC protocol.
func (t *Tower) treeResponse() *towerpb.GetTreeResponse {
	resp := &towerpb.GetTreeResponse{NodeId: t.cfg.NodeID}
	for _, a := range t.Snapshot() {
		resp.Actors = append(resp.Actors, &towerpb.ActorNode{
			ActorId:      uint64(a.ActorID),
			ActorName:    a.ActorName,
			ActorType:    a.ActorType,
			NodeId:       a.NodeID,
			Epoch:        a.Epoch,
			State:        a.State,
			MailboxDepth: a.MailboxDepth,
			Restarts:     a.Restarts,
			SupervisorId: a.SupervisorID,
		})
	}
	return resp
}
