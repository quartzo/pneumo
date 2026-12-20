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
	id       string
	router   *pipelinepb.RouterRef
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
		id:       bc.ActorName,
		router:   pipelinepb.NewRouterRef(refs[0]),
		params:   p,
		interval: interval,
		log:      slog.Default().With("actor_name", bc.ActorName, "actor_type", "source"),
	}
	return actor.Definition{
		Handler: actor.HandlerFunc(func(context.Context, *actor.Message) (proto.Message, error) { return nil, nil }),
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
		s.router.TellRoute(&pipelinepb.TaskEvent{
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
	workers []*pipelinepb.WorkerRef
	next    atomic.Uint64
}

func newRouter(bc actor.BuildContext) (actor.Definition, error) {
	refs, err := refsFor(bc, "worker")
	if err != nil {
		return actor.Definition{}, err
	}
	r := &router{workers: make([]*pipelinepb.WorkerRef, len(refs))}
	for i, ref := range refs {
		r.workers[i] = pipelinepb.NewWorkerRef(ref)
	}
	return actor.Definition{Handler: pipelinepb.NewRouterServer(r)}, nil
}

func (r *router) Route(_ context.Context, msg *pipelinepb.TaskEvent) error {
	i := r.next.Add(1) - 1
	r.workers[i%uint64(len(r.workers))].TellHandle(msg)
	return nil
}

// ---- Worker ----------------------------------------------------------------

type worker struct {
	id         string
	aggregator *pipelinepb.AggregatorRef
}

func newWorker(bc actor.BuildContext) (actor.Definition, error) {
	refs, err := refsFor(bc, "aggregator")
	if err != nil {
		return actor.Definition{}, err
	}
	w := &worker{id: bc.ActorName, aggregator: pipelinepb.NewAggregatorRef(refs[0])}
	return actor.Definition{Handler: pipelinepb.NewWorkerServer(w)}, nil
}

func (w *worker) Handle(_ context.Context, msg *pipelinepb.TaskEvent) error {
	if msg.ShouldPanic {
		panic("injected failure")
	}
	w.aggregator.TellRecord(&pipelinepb.TaskResult{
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

func (a *aggregator) Snapshot(context.Context, *pipelinepb.StatsRequest) (*pipelinepb.StatsSnapshot, error) {
	return &pipelinepb.StatsSnapshot{
		Received:  a.received.Load(),
		Completed: a.completed.Load(),
	}, nil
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
