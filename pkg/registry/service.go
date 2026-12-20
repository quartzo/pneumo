// Package registry implements the node-local well-known name registry as a
// system actor with its own mailbox and loop. It maps names of actors on this
// node to their current ActorRef. There is no replicated registry: a remote
// node that needs a name asks this actor directly.
package registry

import (
	"context"
	"sync"
	"sync/atomic"

	"pneumo/pkg/actor"
	"pneumo/pkg/registryapi"
	"pneumo/pkg/wire"
)

// Binding is the current ActorRef registered under a well-known name.
type Binding struct {
	Name      string
	Ref       actor.ActorRef
	ActorType string
}

type bindCmd struct {
	name      string
	ref       actor.ActorRef
	actorType string
	done      chan struct{}
}

type unbindCmd struct {
	name string
	ref  actor.ActorRef
	done chan struct{}
}

// Service is both the registry actor and the storage behind it. Mutations are
// messages processed by its loop; lookups read an immutable snapshot. Remote
// LookupNameRequest messages arrive in the same mailbox through the runtime.
type Service struct {
	rt       *actor.Runtime
	actorID  actor.ActorID
	mailbox  *actor.Mailbox
	loopDone chan struct{}
	closed   sync.Once

	snapshot atomic.Pointer[map[string]Binding]

	changedMu sync.Mutex
	changed   chan struct{}
}

var _ actor.NameRegistry = (*Service)(nil)

func NewService(rt *actor.Runtime) *Service {
	s := &Service{
		rt:       rt,
		actorID:  actor.SystemRegistryActorID,
		loopDone: make(chan struct{}),
		changed:  make(chan struct{}),
	}
	empty := make(map[string]Binding)
	s.snapshot.Store(&empty)
	s.mailbox = rt.NewMailbox("registry", rt.Epoch())
	rt.RegisterLocal(s.actorID, "", "registry", s.mailbox, actor.StateRunning)

	loop := &actor.Loop{
		ActorID:   s.actorID,
		ActorType: "registry",
		NodeID:    rt.NodeID(),
		Mailbox:   s.mailbox,
		Runtime:   rt,
		Metrics:   actor.NoopMetrics{},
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
		defer close(s.loopDone)
		_ = loop.Run(context.Background())
	}()
	return s
}

// Close stops the registry actor after actors and transports have stopped.
func (s *Service) Close() {
	s.closed.Do(func() {
		s.mailbox.Close()
		<-s.loopDone
	})
}

func (s *Service) handle(msg *actor.Message) {
	switch payload := msg.Payload.(type) {
	case *bindCmd:
		s.bind(payload)
		close(payload.done)
	case *unbindCmd:
		s.unbind(payload)
		close(payload.done)
	default:
		req, err := wire.DecodePayload[*registryapi.LookupNameRequest](msg.Payload)
		if err != nil || req.ReplyTo == nil || req.ReplyTo.Actor == 0 {
			return
		}
		ref, ok := s.Resolve(req.Name)
		resp := &registryapi.LookupNameResponse{Found: ok}
		if ok {
			resp.Realm = ref.Realm
			resp.Node = ref.Node
			resp.Actor = uint64(ref.ActorID)
		}
		reply := actor.ActorRef{
			Realm:   req.ReplyTo.Realm,
			Node:    req.ReplyTo.Node,
			ActorID: actor.ActorID(req.ReplyTo.Actor),
		}
		actor.Tell(s.rt.Target(reply), resp)
	}
	return
}

func (s *Service) bind(cmd *bindCmd) {
	if cmd.name == "" || cmd.ref.ActorID == 0 {
		return
	}
	cur := *s.snapshot.Load()
	next := clone(cur)
	next[cmd.name] = Binding{Name: cmd.name, Ref: cmd.ref, ActorType: cmd.actorType}
	s.publish(next)
}

func (s *Service) unbind(cmd *unbindCmd) {
	cur := *s.snapshot.Load()
	existing, ok := cur[cmd.name]
	if !ok || existing.Ref != cmd.ref {
		return
	}
	next := clone(cur)
	delete(next, cmd.name)
	s.publish(next)
}

func clone(src map[string]Binding) map[string]Binding {
	dst := make(map[string]Binding, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func (s *Service) publish(next map[string]Binding) {
	s.snapshot.Store(&next)
	s.changedMu.Lock()
	close(s.changed)
	s.changed = make(chan struct{})
	s.changedMu.Unlock()
}

func (s *Service) Resolve(name string) (actor.ActorRef, bool) {
	b, ok := (*s.snapshot.Load())[name]
	return b.Ref, ok
}

func (s *Service) Changed() <-chan struct{} {
	s.changedMu.Lock()
	defer s.changedMu.Unlock()
	return s.changed
}

// BindLocal and UnbindLocal enqueue a message in the registry actor mailbox and
// wait for the loop to apply it. This gives lifecycle code (bind on start,
// unbind on crash) a defined happens-before with later lookups.

func (s *Service) BindLocal(name string, ref actor.ActorRef, actorType string) {
	done := make(chan struct{})
	if !s.mailbox.Deliver(&actor.Message{
		Target:  s.rt.LocalRef(s.actorID),
		Payload: &bindCmd{name: name, ref: ref, actorType: actorType, done: done},
	}) {
		return
	}
	select {
	case <-done:
	case <-s.loopDone:
	}
}

func (s *Service) UnbindLocal(name string, ref actor.ActorRef) {
	done := make(chan struct{})
	if !s.mailbox.Deliver(&actor.Message{
		Target:  s.rt.LocalRef(s.actorID),
		Payload: &unbindCmd{name: name, ref: ref, done: done},
	}) {
		return
	}
	select {
	case <-done:
	case <-s.loopDone:
	}
}
