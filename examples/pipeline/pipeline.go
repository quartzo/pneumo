// Package pipeline is the Pneumo proof of concept. The exact same actor
// implementations run in the monolith configuration and across two nodes.
package pipeline

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BurntSushi/toml"
	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	pipelinepb "pneumo/pkg/pb/pipeline"
)

// Factories returns the actor factories for the pipeline example.
func Factories() map[string]actor.Factory {
	return map[string]actor.Factory{
		"source":     newSource,
		"router":     newRouter,
		"worker":     newWorker,
		"aggregator": newAggregator,
	}
}

func decodeParams(bc actor.BuildContext, out any) error {
	raw, ok := bc.Params.(toml.Primitive)
	if !ok {
		return fmt.Errorf("pipeline: actor %s has unexpected params type %T", bc.ActorName, bc.Params)
	}
	if err := toml.PrimitiveDecode(raw, out); err != nil {
		return fmt.Errorf("pipeline: actor %s params: %w", bc.ActorName, err)
	}
	return nil
}

func refsFor(bc actor.BuildContext, name string) ([]actor.Target, error) {
	refs := bc.Deps[name]
	if len(refs) == 0 {
		return nil, fmt.Errorf("pipeline: actor %s requires depends_on %q", bc.ActorName, name)
	}
	return refs, nil
}

// ---- Source ----------------------------------------------------------------

type SourceParams struct {
	Burst      int    `toml:"burst"`
	Interval   string `toml:"interval"`
	PanicEvery int    `toml:"panic_every"`
}

type source struct {
	actorID  actor.ActorID
	router   actor.Target
	params   SourceParams
	interval time.Duration
	log      *slog.Logger

	cancel context.CancelFunc
	done   chan struct{}
}

func newSource(bc actor.BuildContext) (actor.Definition, error) {
	refs, err := refsFor(bc, "router")
	if err != nil {
		return actor.Definition{}, err
	}
	p := SourceParams{Burst: 100, Interval: "2ms"}
	if err := decodeParams(bc, &p); err != nil {
		return actor.Definition{}, err
	}
	interval := time.Duration(0)
	if p.Interval != "" {
		interval, err = time.ParseDuration(p.Interval)
		if err != nil {
			return actor.Definition{}, fmt.Errorf("pipeline: source interval: %w", err)
		}
	}
	s := &source{
		actorID:  bc.ActorID,
		router:   refs[0],
		params:   p,
		interval: interval,
		log:      slog.Default().With("actor_name", bc.ActorName, "actor_type", "source"),
	}
	return actor.Definition{
		Handler: actor.HandlerFunc(func(context.Context, *actor.Message) error { return nil }),
		Init:    s.init,
		Stop:    s.stop,
	}, nil
}

func (s *source) init(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		s.run(runCtx)
	}()
	return nil
}

func (s *source) run(ctx context.Context) {
	if s.params.Burst <= 0 {
		return
	}
	s.log.Info("source burst started", "burst", s.params.Burst, "panic_every", s.params.PanicEvery)
	for i := 0; i < s.params.Burst; i++ {
		if i > 0 && s.interval > 0 {
			timer := time.NewTimer(s.interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		shouldPanic := s.params.PanicEvery > 0 && i > 0 && i%s.params.PanicEvery == 0
		target, ok := actor.ResolveTarget(ctx, s.router)
		if !ok {
			continue
		}
		pipelinepb.NewRouterRef(target).TellRoute(&pipelinepb.TaskEvent{
			Id:          fmt.Sprintf("task-%06d", i),
			Payload:     []byte("pipeline-payload"),
			ShouldPanic: shouldPanic,
		})
	}
	s.log.Info("source burst sent", "burst", s.params.Burst)
}

func (s *source) stop(ctx context.Context) error {
	if s.cancel != nil {
		s.cancel()
	}
	if s.done == nil {
		return nil
	}
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ---- Router ----------------------------------------------------------------

type router struct {
	actorID actor.ActorID
	workers []actor.Target
	next    atomic.Uint64
}

func newRouter(bc actor.BuildContext) (actor.Definition, error) {
	refs, err := refsFor(bc, "worker")
	if err != nil {
		return actor.Definition{}, err
	}
	return actor.Definition{Handler: pipelinepb.NewRouterServer(&router{actorID: bc.ActorID, workers: refs})}, nil
}

func (r *router) Route(ctx context.Context, msg *pipelinepb.TaskEvent) error {
	i := r.next.Add(1) - 1
	target, ok := actor.ResolveTarget(ctx, r.workers[i%uint64(len(r.workers))])
	if !ok {
		return nil
	}
	pipelinepb.NewWorkerRef(target).TellHandle(msg)
	return nil
}

// ---- Worker ----------------------------------------------------------------

type worker struct {
	actorID    actor.ActorID
	id         string
	aggregator actor.Target
}

func newWorker(bc actor.BuildContext) (actor.Definition, error) {
	refs, err := refsFor(bc, "aggregator")
	if err != nil {
		return actor.Definition{}, err
	}
	return actor.Definition{Handler: pipelinepb.NewWorkerServer(&worker{actorID: bc.ActorID, id: bc.ActorName, aggregator: refs[0]})}, nil
}

func (w *worker) Handle(ctx context.Context, msg *pipelinepb.TaskEvent) error {
	if msg.ShouldPanic {
		panic("injected failure")
	}
	target, ok := actor.ResolveTarget(ctx, w.aggregator)
	if !ok {
		return nil
	}
	pipelinepb.NewAggregatorRef(target).TellRecord(&pipelinepb.TaskResult{
		Id:       msg.Id,
		WorkerId: w.id,
		Status:   "ok",
	})
	return nil
}

// ---- Aggregator ------------------------------------------------------------

type AggregatorParams struct {
	SummaryInterval string `toml:"summary_interval"`
}

type aggregator struct {
	id       string
	interval time.Duration
	log      *slog.Logger

	received  atomic.Uint64
	completed atomic.Uint64

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}

	tell func(actor.ActorRef, proto.Message)
}

func newAggregator(bc actor.BuildContext) (actor.Definition, error) {
	p := AggregatorParams{SummaryInterval: "1s"}
	if err := decodeParams(bc, &p); err != nil {
		return actor.Definition{}, err
	}
	interval, err := time.ParseDuration(p.SummaryInterval)
	if err != nil {
		return actor.Definition{}, fmt.Errorf("pipeline: aggregator summary_interval: %w", err)
	}
	if interval <= 0 {
		return actor.Definition{}, fmt.Errorf("pipeline: aggregator summary_interval must be positive")
	}
	a := &aggregator{
		id:       bc.ActorName,
		interval: interval,
		log:      slog.Default().With("actor_name", bc.ActorName, "actor_type", "aggregator"),
		tell:     bc.Tell,
	}
	return actor.Definition{
		Handler: pipelinepb.NewAggregatorServer(a),
		Init:    a.init,
		Stop:    a.stop,
	}, nil
}

func (a *aggregator) init(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	a.mu.Lock()
	a.cancel = cancel
	a.done = done
	a.mu.Unlock()
	go func() {
		defer close(done)
		ticker := time.NewTicker(a.interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				a.logSummary()
			}
		}
	}()
	return nil
}

func (a *aggregator) logSummary() {
	a.log.Info("aggregator summary",
		"received", a.received.Load(),
		"completed", a.completed.Load(),
	)
}

func (a *aggregator) Record(_ context.Context, _ *pipelinepb.TaskResult) error {
	a.received.Add(1)
	a.completed.Add(1)
	return nil
}

func (a *aggregator) Snapshot(_ context.Context, req *pipelinepb.StatsRequest) error {
	if req.GetReplyActor() == 0 || a.tell == nil {
		return nil
	}
	a.tell(actor.ActorRef{
		Realm:   req.GetReplyRealm(),
		Node:    req.GetReplyNode(),
		ActorID: actor.ActorID(req.GetReplyActor()),
	}, &pipelinepb.StatsSnapshot{
		Received:  a.received.Load(),
		Completed: a.completed.Load(),
	})
	return nil
}

func (a *aggregator) stop(ctx context.Context) error {
	a.mu.Lock()
	cancel := a.cancel
	done := a.done
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	a.logSummary()
	return nil
}
