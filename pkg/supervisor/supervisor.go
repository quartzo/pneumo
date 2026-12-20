package supervisor

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"time"

	"pneumo/pkg/actor"
)

// Options are inherited by a supervisor and all nested supervisors.
type Options struct {
	Runtime      *actor.Runtime
	Metrics      actor.Metrics
	Logger       *slog.Logger
	Store        *ViewStore
	BootTimeout  time.Duration
	DrainTimeout time.Duration
	Now          func() time.Time
	WorkDir      string
	Env          map[string]string

	// Observability callbacks; supervision never depends on them.
	OnActorStarted func(ActorView)
	OnActorDown    func(ActorView, string)
}

func (o *Options) applyDefaults() {
	if o.Metrics == nil {
		o.Metrics = actor.NoopMetrics{}
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if o.Store == nil {
		o.Store = NewViewStore()
	}
	if o.BootTimeout <= 0 {
		o.BootTimeout = 30 * time.Second
	}
	if o.DrainTimeout <= 0 {
		o.DrainTimeout = 5 * time.Second
	}
	if o.Now == nil {
		o.Now = time.Now
	}
}

type startCmd struct {
	ctx  context.Context
	done chan error
}

type stopCmd struct {
	graceful bool
	done     chan struct{}
}

// Handle is the external control surface of one supervisor actor. It is used
// by the node manager for the root and by a parent supervisor for a nested
// supervisor child. Supervision decisions happen only in the actor loop.
type Handle struct {
	supervisor *Supervisor
	actorID    actor.ActorID
	done       chan struct{}
}

func (h *Handle) ActorID() actor.ActorID { return h.actorID }
func (h *Handle) Done() <-chan struct{}  { return h.done }

// Start asks the supervisor actor to start its children in order.
func (h *Handle) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	result := make(chan error, 1)
	msg := &actor.Message{
		Target: h.supervisor.opts.Runtime.LocalRef(h.actorID),

		Payload: &startCmd{ctx: ctx, done: result},
	}
	if !h.supervisor.mailbox.Deliver(msg) {
		return fmt.Errorf("supervisor %s is not accepting start", h.supervisor.id)
	}
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stop requests a graceful (or forced) stop of the complete subtree.
func (h *Handle) Stop(ctx context.Context) error {
	return h.stop(ctx, true)
}

func (h *Handle) stop(ctx context.Context, graceful bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan struct{})
	msg := &actor.Message{
		Target: h.supervisor.opts.Runtime.LocalRef(h.actorID),

		Payload: &stopCmd{graceful: graceful, done: done},
	}
	if !h.supervisor.mailbox.Deliver(msg) {
		select {
		case <-h.done:
			return nil
		default:
			return fmt.Errorf("supervisor %s is not running", h.supervisor.id)
		}
	}
	select {
	case <-done:
		select {
		case <-h.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

type childState struct {
	spec    *ChildSpec
	running bool

	actorID actor.ActorID // actor child ID or nested supervisor actor ID
	monitor actor.MonitorRef
	mailbox *actor.Mailbox
	def     *actor.Definition
	cancel  context.CancelFunc
	done    chan struct{}
	handle  *Handle // nested supervisor

	restarts uint64
}

// Supervisor is one supervisor actor. All child state is owned by its loop.
type Supervisor struct {
	id            string
	applicationID string
	spec          *Spec
	opts          Options
	selfID        actor.ActorID
	mailbox       *actor.Mailbox
	children      []*childState
	times         []time.Time
	started       bool
	terminated    bool
}

// Spawn creates the supervisor actor (mailbox + loop) without starting its
// children yet. Start sends the boot command.
func Spawn(spec *Spec, opts Options) (*Handle, error) {
	if spec == nil {
		return nil, fmt.Errorf("supervisor: nil spec")
	}
	if opts.Runtime == nil {
		return nil, fmt.Errorf("supervisor: runtime is required")
	}
	opts.applyDefaults()
	if err := validateSpec(spec); err != nil {
		return nil, err
	}

	appID := spec.ApplicationID
	if appID == "" {
		appID = spec.ID
	}
	s := &Supervisor{
		id:            spec.ID,
		applicationID: appID,
		spec:          spec,
		opts:          opts,
		children:      make([]*childState, 0, len(spec.Children)),
	}
	for _, child := range spec.Children {
		s.children = append(s.children, &childState{spec: child})
	}

	rt := opts.Runtime
	s.selfID = rt.NextActorID()
	s.mailbox = rt.NewMailbox("supervisor", rt.Epoch())
	h := &Handle{supervisor: s, actorID: s.selfID, done: make(chan struct{})}
	rt.RegisterLocal(s.selfID, "", "supervisor", s.mailbox, actor.StateStarting)

	loop := &actor.Loop{
		ActorID:   s.selfID,
		ActorType: "supervisor",
		NodeID:    rt.NodeID(),
		Mailbox:   s.mailbox,
		Runtime:   rt,
		Metrics:   opts.Metrics,
		Behavior: func(ctx context.Context, ac *actor.ActorContext) error {
			for {
				msg, err := ac.Next(ctx)
				if err != nil {
					return nil
				}
				s.handle(msg)
				ac.Consume(msg)
			}
		},
	}
	go func() {
		crash := loop.Run(context.Background())
		if crash != nil {
			// A supervisor handler panic is a bug, but its children must not
			// become orphans. The loop has already stopped, so child state can
			// be cleaned safely here before the parent receives DOWN.
			s.emergencyStop()
			rt.RemoveLocal(s.selfID, crash.Reason)
		}
		close(h.done)
	}()
	return h, nil
}

func validateSpec(spec *Spec) error {
	if spec.ID == "" {
		return fmt.Errorf("supervisor: id is required")
	}
	switch spec.Strategy {
	case StrategyOneForOne, StrategyRestForOne, StrategyOneForAll:
	default:
		return fmt.Errorf("supervisor %s: invalid strategy %q", spec.ID, spec.Strategy)
	}
	seen := make(map[string]bool, len(spec.Children))
	for _, child := range spec.Children {
		if child == nil || child.Name == "" {
			return fmt.Errorf("supervisor %s: child with empty name", spec.ID)
		}
		if seen[child.Name] {
			return fmt.Errorf("supervisor %s: duplicate child %q", spec.ID, child.Name)
		}
		seen[child.Name] = true
		if (child.Actor == nil) == (child.Supervisor == nil) {
			return fmt.Errorf("supervisor %s: child %q must be exactly one of actor or supervisor", spec.ID, child.Name)
		}
		if child.Supervisor != nil {
			if err := validateSpec(child.Supervisor); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Supervisor) handle(msg *actor.Message) {
	switch cmd := msg.Payload.(type) {
	case *startCmd:
		if s.started {
			cmd.done <- fmt.Errorf("supervisor %s already started", s.id)
			return
		}
		err := s.boot(cmd.ctx)
		if err != nil {
			s.terminate("init", false)
		} else {
			s.started = true
			s.opts.Runtime.SetLocalState(s.selfID, actor.StateRunning)
		}
		cmd.done <- err
	case *stopCmd:
		s.terminate("shutdown", cmd.graceful)
		close(cmd.done)
	case *actor.MonitorDown:
		if s.started && !s.terminated {
			s.onDown(cmd)
		}
	}
}

func (s *Supervisor) boot(ctx context.Context) error {
	for _, child := range s.children {
		if err := s.startChild(ctx, child); err != nil {
			return fmt.Errorf("supervisor %s: start child %s: %w", s.id, child.spec.Name, err)
		}
	}
	return nil
}

func (s *Supervisor) startChild(ctx context.Context, child *childState) error {
	if child.spec.Actor != nil {
		if child.spec.Actor.WaitDeps != nil {
			if err := child.spec.Actor.WaitDeps(ctx); err != nil {
				return err
			}
		}
		return s.startActorChild(child)
	}
	return s.startSupervisorChild(ctx, child)
}

func (s *Supervisor) startActorChild(child *childState) error {
	spec := child.spec.Actor
	rt := s.opts.Runtime
	oldID := child.actorID
	if oldID != 0 {
		s.opts.Store.RemoveActor(oldID)
	}
	rtState := s.opts.Store

	actorID := rt.NextActorID()
	epoch := rt.Epoch()
	mb := rt.NewMailbox(spec.Type, epoch)
	actorCtx, cancel := context.WithCancel(context.Background())

	child.actorID = actorID
	child.mailbox = mb
	child.cancel = cancel
	child.running = false
	child.monitor = 0
	child.done = nil
	child.handle = nil
	child.def = nil

	rt.RegisterLocal(actorID, spec.Name, spec.Type, mb, actor.StateStarting)
	rtState.Put(ActorView{
		ApplicationID: s.applicationID,
		ActorID:       actorID,
		ActorName:     spec.Name,
		ActorType:     spec.Type,
		NodeID:        rt.NodeID(),
		Epoch:         epoch,
		State:         actor.StateStarting,
		Restarts:      child.restarts,
		SupervisorID:  s.id,
	}, mb)

	def, err := safeBuild(spec.Factory, actor.BuildContext{
		ActorID:   actorID,
		ActorName: spec.Name,
		ActorType: spec.Type,
		NodeID:    rt.NodeID(),
		Index:     spec.Index,
		Params:    spec.Params,
		Deps:      spec.Deps,
		WorkDir:   s.opts.WorkDir,
		Env:       cloneEnv(s.opts.Env),
		Tell: func(ref actor.ActorRef, payload any) {
			actor.Tell(rt.Target(ref), payload)
		},
	})
	if err == nil && def.Run == nil {
		err = fmt.Errorf("factory returned no behavior")
	}
	if err == nil && def.Init != nil {
		err = safeCall1(def.Init, actorCtx)
	}
	if err != nil {
		cancel()
		mb.Close()
		rt.RemoveLocal(actorID, "init")
		rtState.SetState(actorID, actor.StateCrashed)
		if s.opts.OnActorDown != nil {
			s.opts.OnActorDown(s.view(child), "init")
		}
		return err
	}

	monitor, ok := rt.Monitor(s.selfID, actorID)
	if !ok {
		cancel()
		mb.Close()
		rt.RemoveLocal(actorID, "init")
		rtState.SetState(actorID, actor.StateCrashed)
		return fmt.Errorf("could not monitor actor %s", spec.Name)
	}
	done := make(chan struct{})
	loop := &actor.Loop{
		ActorID:   actorID,
		ActorType: spec.Type,
		NodeID:    rt.NodeID(),
		Mailbox:   mb,
		Runtime:   rt,
		Metrics:   s.opts.Metrics,
		Behavior:  def.Run,
	}
	go func() {
		crash := loop.Run(actorCtx)
		close(done)
		if crash != nil {
			// Runtime death notification: remove the local incarnation and
			// let Monitor deliver DOWN to this supervisor's mailbox.
			rt.RemoveLocal(actorID, crash.Reason)
			return
		}
		select {
		case <-actorCtx.Done():
			return // intentional stop/drain; supervisor tears down itself
		default:
			rt.RemoveLocal(actorID, "exit")
		}
	}()

	child.def = &def
	child.done = done
	child.monitor = monitor
	child.running = true
	rt.SetLocalState(actorID, actor.StateRunning)
	rtState.SetState(actorID, actor.StateRunning)
	if s.opts.OnActorStarted != nil {
		s.opts.OnActorStarted(s.view(child))
	}
	return nil
}

func (s *Supervisor) view(child *childState) ActorView {
	spec := child.spec.Actor
	return ActorView{
		ApplicationID: s.applicationID,
		ActorID:       child.actorID,
		ActorName:     spec.Name,
		ActorType:     spec.Type,
		NodeID:        s.opts.Runtime.NodeID(),
		Epoch:         s.opts.Runtime.Epoch(),
		State:         actor.StateRunning,
		Restarts:      child.restarts,
		SupervisorID:  s.id,
	}
}

func (s *Supervisor) startSupervisorChild(ctx context.Context, child *childState) error {
	handle, err := Spawn(child.spec.Supervisor, s.opts)
	if err != nil {
		return err
	}
	monitor, ok := s.opts.Runtime.Monitor(s.selfID, handle.ActorID())
	if !ok {
		_ = handle.stop(context.Background(), false)
		return fmt.Errorf("could not monitor supervisor %s", child.spec.Name)
	}
	oldID := child.actorID
	child.actorID = handle.ActorID()
	child.handle = handle
	child.monitor = monitor
	child.running = false
	if oldID != 0 && oldID != child.actorID {
		// No actor views belong to the supervisor itself; any old subtree was
		// already removed by its terminate path.
	}
	if err := handle.Start(ctx); err != nil {
		s.opts.Runtime.Demonitor(monitor)
		child.monitor = 0
		child.handle = nil
		child.actorID = 0
		child.running = false
		select {
		case <-handle.Done():
		case <-time.After(time.Second):
		}
		return err
	}
	child.running = true
	return nil
}

func (s *Supervisor) onDown(down *actor.MonitorDown) {
	var child *childState
	for _, c := range s.children {
		if c.monitor == down.Ref && c.actorID == down.Target.ActorID {
			child = c
			break
		}
	}
	if child == nil {
		return // stale DOWN from an expected stop or a superseded incarnation
	}
	child.monitor = 0
	if child.spec.Actor != nil {
		s.reapCrashedActor(child, down.Reason)
	} else {
		if child.handle != nil {
			select {
			case <-child.handle.Done():
			case <-time.After(time.Second):
			}
		}
		child.handle = nil
		child.running = false
		child.actorID = 0
	}
	s.handleFailure(child, down.Reason)
}

func (s *Supervisor) reapCrashedActor(child *childState, reason string) {
	if child.done != nil {
		<-child.done // the loop already ended before RemoveLocal fired DOWN
	}
	if child.mailbox != nil {
		child.mailbox.Close()
	}
	if child.def != nil && child.def.Stop != nil {
		callStop(child.def.Stop)
	}
	if child.cancel != nil {
		child.cancel()
	}
	s.opts.Store.SetState(child.actorID, actor.StateCrashed)
	if s.opts.OnActorDown != nil {
		s.opts.OnActorDown(s.view(child), reason)
	}
	child.running = false
	child.mailbox = nil
	child.def = nil
	child.cancel = nil
	child.done = nil
}

func (s *Supervisor) allowRestart(now time.Time) bool {
	cutoff := now.Add(-s.spec.Window)
	kept := s.times[:0]
	for _, ts := range s.times {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	s.times = kept
	return len(s.times) < s.spec.MaxRestarts
}

func (s *Supervisor) handleFailure(crashed *childState, reason string) {
	if s.terminated {
		return
	}
	now := s.opts.Now()
	if !s.allowRestart(now) {
		s.opts.Logger.Error("supervisor restart intensity reached",
			"supervisor", s.id, "child", crashed.spec.Name)
		s.terminate("max_restarts", false)
		return
	}
	s.times = append(s.times, now)

	var batch []*childState
	switch s.spec.Strategy {
	case StrategyOneForAll:
		batch = append(batch, s.children...)
	case StrategyRestForOne:
		idx := s.childIndex(crashed)
		batch = append(batch, s.children[idx:]...)
	default:
		batch = []*childState{crashed}
	}

	// Stop older siblings in reverse boot order before restarting forward.
	for i := len(batch) - 1; i >= 0; i-- {
		child := batch[i]
		if child == crashed {
			continue
		}
		if child.running {
			s.stopChild(child, false, s.spec.Strategy, true)
		}
	}

	for _, child := range batch {
		metricReason := reason
		if child != crashed {
			metricReason = s.spec.Strategy
		}
		if err := s.restartChild(child, metricReason); err != nil {
			s.opts.Logger.Error("child restart failed",
				"supervisor", s.id, "child", child.spec.Name, "err", err)
			s.handleFailure(child, "init")
			return
		}
	}
}

func (s *Supervisor) restartChild(child *childState, reason string) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.opts.BootTimeout)
	defer cancel()
	if child.spec.Actor != nil {
		if child.spec.Actor.WaitDeps != nil {
			if err := child.spec.Actor.WaitDeps(ctx); err != nil {
				return err
			}
		}
		if err := s.startActorChild(child); err != nil {
			return err
		}
		child.restarts++
		s.opts.Store.SetRestarts(child.actorID, child.restarts)
		s.opts.Metrics.ActorRestarted(s.opts.Runtime.NodeID(), child.spec.Actor.Type, reason)
		return nil
	}
	if err := s.startSupervisorChild(ctx, child); err != nil {
		return err
	}
	child.restarts++
	return nil
}

func (s *Supervisor) childIndex(target *childState) int {
	for i, c := range s.children {
		if c == target {
			return i
		}
	}
	return 0
}

// stopChild stops one running child. reason is used for ActorDown and
// graceful controls BeginDrain + FIFO drain.
func (s *Supervisor) stopChild(child *childState, graceful bool, reason string, removeView bool) {
	if child.spec.Actor != nil {
		id := child.actorID
		if child.monitor != 0 {
			s.opts.Runtime.Demonitor(child.monitor)
			child.monitor = 0
		}
		if child.running {
			if graceful && child.mailbox != nil {
				s.opts.Runtime.SetLocalState(id, actor.StateDraining)
				child.mailbox.BeginDrain()
				if !waitDone(child.done, s.opts.DrainTimeout) {
					if child.cancel != nil {
						child.cancel()
					}
					child.mailbox.Close()
					if child.done != nil {
						<-child.done
					}
				}
			} else {
				if child.cancel != nil {
					child.cancel()
				}
				if child.mailbox != nil {
					child.mailbox.Close()
				}
				if child.done != nil {
					<-child.done
				}
			}
			if child.def != nil && child.def.Stop != nil {
				callStop(child.def.Stop)
			}
			if child.cancel != nil {
				child.cancel()
			}
			if child.mailbox != nil {
				child.mailbox.Close()
			}
			s.opts.Runtime.RemoveLocal(id, reason)
			if s.opts.OnActorDown != nil {
				s.opts.OnActorDown(s.view(child), reason)
			}
		}
		if removeView && id != 0 {
			s.opts.Store.RemoveActor(id)
		}
		child.running = false
		child.mailbox = nil
		child.def = nil
		child.cancel = nil
		child.done = nil
		if removeView {
			child.actorID = 0
		}
		return
	}

	// Nested supervisor child.
	if child.monitor != 0 {
		s.opts.Runtime.Demonitor(child.monitor)
		child.monitor = 0
	}
	if child.handle != nil {
		_ = child.handle.stop(context.Background(), graceful)
		child.handle = nil
	}
	child.running = false
	child.actorID = 0
}

func (s *Supervisor) terminate(reason string, graceful bool) {
	if s.terminated {
		return
	}
	s.terminated = true
	for i := len(s.children) - 1; i >= 0; i-- {
		child := s.children[i]
		if child.running {
			s.stopChild(child, graceful, reason, true)
		} else if child.spec.Supervisor != nil && child.handle != nil {
			_ = child.handle.stop(context.Background(), false)
			child.handle = nil
		}
	}
	s.opts.Store.RemoveSupervisor(s.id)
	s.opts.Runtime.RemoveLocal(s.selfID, reason)
	s.mailbox.Close()
}

// emergencyStop runs after an unexpected supervisor-handler panic, when the
// supervisor loop has already returned. No other goroutine mutates children.
func (s *Supervisor) emergencyStop() {
	if s.terminated {
		return
	}
	s.terminated = true
	for i := len(s.children) - 1; i >= 0; i-- {
		child := s.children[i]
		if child.running {
			s.stopChild(child, false, "supervisor_crash", true)
		} else if child.spec.Supervisor != nil && child.handle != nil {
			_ = child.handle.stop(context.Background(), false)
			child.handle = nil
		}
	}
	s.opts.Store.RemoveSupervisor(s.id)
}

func waitDone(done <-chan struct{}, timeout time.Duration) bool {
	if done == nil {
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func cloneEnv(env map[string]string) map[string]string {
	if len(env) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(env))
	for k, v := range env {
		out[k] = v
	}
	return out
}

func safeBuild(factory actor.Factory, bc actor.BuildContext) (def actor.Definition, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("factory panic: %v", rec)
		}
	}()
	return factory(bc)
}

func safeCall1(fn func(context.Context) error, ctx context.Context) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("panic: %v\n%s", rec, debug.Stack())
		}
	}()
	return fn(ctx)
}

func callStop(fn func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			_ = recover()
		}()
		_ = fn(ctx)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}
