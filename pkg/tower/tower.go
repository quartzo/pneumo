// Package tower implements the node manager and the Tower control actor.
// Supervision itself lives in pkg/supervisor: each root supervisor is an
// independent application; this package starts/stops all roots and exposes
// the Tower actor on the node's normal actor transport. There is no separate
// Tower listener or control endpoint.
package tower

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	towerpb "pneumo/pkg/pb/tower"
	"pneumo/pkg/supervisor"
	"pneumo/pkg/transport"
)

// towerActorName is the well-known name under which the Tower system actor is
// registered in the node's normal name registry. Clients resolve this name to
// the Tower ActorRef; there is no dedicated control port.
const towerActorName = "__tower"

type Options struct {
	Config           *Config
	Runtime          *actor.Runtime
	Metrics          actor.Metrics
	Bus              *observability.EventBus
	Factories        map[string]actor.Factory
	Logger           *slog.Logger
	Now              func() time.Time
	DisableDirectory bool // worker nodes: realm DirectoryActor belongs to the Tower host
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
	rootSpecs []*supervisor.Spec
	workDir   string
	env       map[string]string

	bootMu       sync.Mutex
	booted       bool
	roots        []*supervisor.Handle
	closing      sync.Once
	shuttingDown atomic.Bool
	rootDone     chan string

	directory *directoryActor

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

	rootSpecs, err := buildSupervisorTree(cfg, opts.Runtime, opts.Factories)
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
		rootSpecs: rootSpecs,
		workDir:   cfg.WorkDir,
		env:       effectiveEnv(cfg.Env),
		rootDone:  make(chan string, 1),
	}
	t.startAPIActor()
	if !opts.DisableDirectory {
		t.directory = newDirectoryActor(t.rt, cfg, logger)
	}
	return t, nil
}

// buildSupervisorTree converts the declarative TOML forest into immutable
// supervisor specs. Every supervisor with an empty parent is the root of an
// independent application. The node manager only starts those roots.
func buildSupervisorTree(cfg *Config, rt *actor.Runtime, factories map[string]actor.Factory) ([]*supervisor.Spec, error) {
	supSpecs := make(map[string]*supervisor.Spec, len(cfg.Supervisors))
	for _, sc := range cfg.Supervisors {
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
		type remoteDep struct{ node, name string }
		var localNames []string
		var remoteDeps []remoteDep
		for _, depName := range decl.DependsOn {
			depDecl := decls[depName]
			for _, name := range depDecl.InstanceIDs() {
				if depDecl.Node == cfg.NodeID {
					localNames = append(localNames, name)
					deps[depName] = append(deps[depName], rt.NameTarget(name))
				} else {
					remoteDeps = append(remoteDeps, remoteDep{node: depDecl.Node, name: name})
					deps[depName] = append(deps[depName], rt.RemoteNameTarget(depDecl.Node, name))
				}
			}
		}
		var waitDeps func(ctx context.Context) error
		if len(localNames) > 0 || len(remoteDeps) > 0 {
			localNames := append([]string(nil), localNames...)
			remoteDeps := append([]remoteDep(nil), remoteDeps...)
			waitDeps = func(ctx context.Context) error {
				for _, name := range localNames {
					if err := rt.WaitLocalName(ctx, name); err != nil {
						return fmt.Errorf("waiting for local dependency %q: %w", name, err)
					}
				}
				for _, dep := range remoteDeps {
					if err := rt.WaitRemoteName(ctx, dep.node, dep.name); err != nil {
						return fmt.Errorf("waiting for remote dependency %s/%s: %w", dep.node, dep.name, err)
					}
				}
				return nil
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
					WaitDeps: waitDeps,
					Deps:     deps,
					Factory:  factory,
				},
			})
		}
	}

	var roots []*supervisor.Spec
	for _, sc := range cfg.Supervisors {
		spec := supSpecs[sc.ID]
		if sc.Parent == "" {
			roots = append(roots, spec)
			continue
		}
		parent := supSpecs[sc.Parent]
		parent.Children = append(parent.Children, &supervisor.ChildSpec{
			Name:       sc.ID,
			Order:      sc.Order,
			Supervisor: spec,
		})
	}
	for _, root := range roots {
		prepareTree(root, root.ID)
	}
	return roots, nil
}

func prepareTree(spec *supervisor.Spec, applicationID string) {
	spec.ApplicationID = applicationID
	sort.Slice(spec.Children, func(i, j int) bool {
		if spec.Children[i].Order != spec.Children[j].Order {
			return spec.Children[i].Order < spec.Children[j].Order
		}
		return spec.Children[i].Name < spec.Children[j].Name
	})
	for _, child := range spec.Children {
		if child.Supervisor != nil {
			prepareTree(child.Supervisor, applicationID)
		}
	}
}

// Bus returns the Tower event bus, primarily for tests and embedded callers.
func (t *Tower) Bus() *observability.EventBus { return t.bus }

// RootDone reports the first application root supervisor that terminated
// unexpectedly. The Tower host uses it to detect node failure and schedule a
// restart; explicit Shutdown does not report here.
func (t *Tower) RootDone() <-chan string { return t.rootDone }

// Boot starts every configured application (root supervisor) concurrently.
// Applications are independent: a root that fails to start is logged and does
// not prevent the others from running. If every configured root fails, Boot
// returns the first error.
func (t *Tower) Boot(ctx context.Context) error {
	t.bootMu.Lock()
	defer t.bootMu.Unlock()
	if t.booted {
		return fmt.Errorf("tower: already booted")
	}

	bootCtx, cancelBoot := context.WithTimeout(ctx, t.cfg.BootTimeout.Duration)
	defer cancelBoot()

	type result struct {
		handle *supervisor.Handle
		err    error
	}
	results := make([]result, len(t.rootSpecs))
	var wg sync.WaitGroup
	for i, spec := range t.rootSpecs {
		root, err := supervisor.Spawn(spec, supervisor.Options{
			Runtime:      t.rt,
			Metrics:      t.metrics,
			Logger:       t.logger,
			Store:        t.store,
			BootTimeout:  t.cfg.BootTimeout.Duration,
			DrainTimeout: t.cfg.DrainTimeout.Duration,
			Now:          t.now,
			WorkDir:      t.workDir,
			Env:          t.env,
			OnActorStarted: func(v supervisor.ActorView) {
				t.publish(&towerpb.TowerEvent{Event: &towerpb.TowerEvent_ActorStarted{
					ActorStarted: &towerpb.ActorStarted{
						ApplicationId:  v.ApplicationID,
						ActorId:        uint64(v.ActorID),
						ActorName:      v.ActorName,
						ActorType:      v.ActorType,
						NodeId:         v.NodeID,
						NodeInstanceId: v.Epoch,
						RealmId:        t.rt.Realm(),
					},
				}})
			},
			OnActorDown: func(v supervisor.ActorView, reason string) {
				t.publish(&towerpb.TowerEvent{Event: &towerpb.TowerEvent_ActorDown{
					ActorDown: &towerpb.ActorDownEvent{
						ApplicationId:  v.ApplicationID,
						ActorId:        uint64(v.ActorID),
						ActorName:      v.ActorName,
						ActorType:      v.ActorType,
						NodeId:         v.NodeID,
						NodeInstanceId: v.Epoch,
						Reason:         reason,
						RealmId:        t.rt.Realm(),
					},
				}})
			},
		})
		if err != nil {
			results[i].err = err
			continue
		}
		results[i].handle = root
		wg.Add(1)
		go func(idx int, h *supervisor.Handle) {
			defer wg.Done()
			results[idx].err = h.Start(bootCtx)
		}(i, root)
	}
	wg.Wait()

	var started []*supervisor.Handle
	var startedApps []string
	var firstErr error
	for i, res := range results {
		if res.err != nil {
			t.logger.Error("application failed to start", "application", t.rootSpecs[i].ID, "err", res.err)
			if firstErr == nil {
				firstErr = res.err
			}
			if res.handle != nil {
				_ = res.handle.Stop(context.Background())
			}
			continue
		}
		if res.handle != nil {
			started = append(started, res.handle)
			startedApps = append(startedApps, t.rootSpecs[i].ID)
		}
	}
	if len(t.rootSpecs) > 0 && len(started) == 0 {
		return fmt.Errorf("tower: no application started: %w", firstErr)
	}
	t.roots = started
	t.booted = true
	for i, root := range started {
		appID := startedApps[i]
		go func() {
			<-root.Done()
			if t.shuttingDown.Load() {
				return
			}
			t.logger.Error("application root terminated", "application", appID)
			select {
			case t.rootDone <- appID:
			default:
			}
		}()
	}

	t.publish(&towerpb.TowerEvent{Event: &towerpb.TowerEvent_TransportMode{
		TransportMode: &towerpb.TransportMode{NodeId: t.cfg.NodeID, Mode: transport.ModeInMemory},
	}})
	t.publish(&towerpb.TowerEvent{Event: &towerpb.TowerEvent_TransportMode{
		TransportMode: &towerpb.TransportMode{NodeId: t.cfg.NodeID, Mode: transport.ModeRedis},
	}})
	return nil
}

// Run boots the local applications and blocks until ctx is canceled, then
// performs graceful shutdown. It does not open any control listener.
func (t *Tower) Run(ctx context.Context) error {
	if err := t.Boot(ctx); err != nil {
		t.Shutdown()
		return err
	}
	<-ctx.Done()
	t.Shutdown()
	return nil
}

func (t *Tower) publish(ev *towerpb.TowerEvent) {
	t.bus.Publish(ev)
	t.enqueueTowerEvent(ev)
}

// Shutdown stops every application root independently and then stops the
// Tower control actor. It is idempotent.
func (t *Tower) Shutdown() {
	t.closing.Do(func() {
		t.shuttingDown.Store(true)
		t.bootMu.Lock()
		roots := t.roots
		t.roots = nil
		t.booted = false
		t.bootMu.Unlock()
		for i := len(roots) - 1; i >= 0; i-- {
			_ = roots[i].Stop(context.Background())
		}
		t.stopAPIActor()
		t.bus.Close()
	})
}

// ActorSnapshot is one live or crashed local actor as shown by tree.
type ActorSnapshot struct {
	ApplicationID  string
	ActorID        actor.ActorID
	ActorName      string
	ActorType      string
	NodeID         string // operator-facing alias
	NodeInstanceID uint64
	RealmID        uint64
	State          string
	MailboxDepth   uint64
	Restarts       uint64
	SupervisorID   string
}

// Snapshot reads the observability view published by supervisor actors. It is
// not used for supervision decisions.
func (t *Tower) Snapshot() []ActorSnapshot {
	views := t.store.Actors()
	out := make([]ActorSnapshot, 0, len(views))
	for _, v := range views {
		out = append(out, ActorSnapshot{
			ApplicationID:  v.ApplicationID,
			ActorID:        v.ActorID,
			ActorName:      v.ActorName,
			ActorType:      v.ActorType,
			NodeID:         v.NodeID,
			NodeInstanceID: v.Epoch,
			RealmID:        t.rt.Realm(),
			State:          string(v.State),
			MailboxDepth:   v.MailboxDepth,
			Restarts:       v.Restarts,
			SupervisorID:   v.SupervisorID,
		})
	}
	return out
}

// treeResponse builds the Tower snapshot sent to GetTreeRequest callers.
func (t *Tower) treeResponse() *towerpb.GetTreeResponse {
	resp := &towerpb.GetTreeResponse{NodeId: t.cfg.NodeID}
	for _, a := range t.Snapshot() {
		resp.Actors = append(resp.Actors, &towerpb.ActorNode{
			ApplicationId:  a.ApplicationID,
			ActorId:        uint64(a.ActorID),
			ActorName:      a.ActorName,
			ActorType:      a.ActorType,
			NodeId:         a.NodeID,
			NodeInstanceId: a.NodeInstanceID,
			RealmId:        a.RealmID,
			State:          a.State,
			MailboxDepth:   a.MailboxDepth,
			Restarts:       a.Restarts,
			SupervisorId:   a.SupervisorID,
		})
	}
	return resp
}
