// Package registry implements the well-known name registry as a special
// system actor with its own mailbox and loop. It maps names to immutable
// ActorRefs; it is not the actor identity and it is not the local mailbox
// directory.
package registry

import (
	"context"
	"sync"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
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

type clearNodeCmd struct {
	nodeID string
	done   chan struct{}
}

// Service is the special registry actor. Its mailbox serializes all mutations;
// readers use an immutable snapshot so Tell does not perform a message round
// trip just to resolve a name.
type Service struct {
	mailbox  *actor.Mailbox
	loopDone chan struct{}
	closed   sync.Once

	snapshot atomic.Pointer[map[string]Binding]

	changedMu sync.Mutex
	changed   chan struct{}
}

var _ actor.NameRegistry = (*Service)(nil)

func NewService() *Service {
	s := &Service{
		mailbox:  actor.NewMailbox(0, nil),
		loopDone: make(chan struct{}),
		changed:  make(chan struct{}),
	}
	empty := make(map[string]Binding)
	s.snapshot.Store(&empty)
	loop := &actor.Loop{
		ActorType: "registry",
		Mailbox:   s.mailbox,
		Handler:   actor.HandlerFunc(s.handle),
		Metrics:   actor.NoopMetrics{},
	}
	go func() {
		defer close(s.loopDone)
		_ = loop.Run(context.Background())
	}()
	return s
}

// Close stops the registry actor. It is called after actors and transports.
func (s *Service) Close() {
	s.closed.Do(func() {
		s.mailbox.Close()
		<-s.loopDone
	})
}

func (s *Service) handle(_ context.Context, msg *actor.Message) (proto.Message, error) {
	switch cmd := msg.Payload.(type) {
	case *bindCmd:
		s.bind(cmd)
		close(cmd.done)
	case *unbindCmd:
		s.unbind(cmd)
		close(cmd.done)
	case *clearNodeCmd:
		s.clearNode(cmd)
		close(cmd.done)
	}
	return nil, nil
}

func (s *Service) bind(cmd *bindCmd) {
	if cmd.name == "" || cmd.ref.ActorID == 0 {
		return
	}
	cur := *s.snapshot.Load()
	if existing, ok := cur[cmd.name]; ok && existing.Ref.NodeID != cmd.ref.NodeID {
		// First owner wins. This prevents a remote registration from stealing
		// a name already owned by another node.
		return
	}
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

func (s *Service) clearNode(cmd *clearNodeCmd) {
	cur := *s.snapshot.Load()
	next := clone(cur)
	changed := false
	for name, b := range next {
		if b.Ref.NodeID == cmd.nodeID {
			delete(next, name)
			changed = true
		}
	}
	if changed {
		s.publish(next)
	}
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

// All mutation methods enqueue a message in the registry actor's mailbox and
// wait for the loop to apply it. This gives lifecycle code (bind on start,
// unbind on crash) a defined happens-before with subsequent name lookups.

func (s *Service) BindLocal(name string, ref actor.ActorRef, actorType string) {
	s.submit(&bindCmd{name: name, ref: ref, actorType: actorType})
}

func (s *Service) BindRemote(name string, ref actor.ActorRef, actorType string) {
	s.submit(&bindCmd{name: name, ref: ref, actorType: actorType})
}

func (s *Service) UnbindLocal(name string, ref actor.ActorRef) {
	s.submit(&unbindCmd{name: name, ref: ref})
}

func (s *Service) UnbindRemote(name string, ref actor.ActorRef) {
	s.submit(&unbindCmd{name: name, ref: ref})
}

func (s *Service) ClearNode(nodeID string) {
	s.submit(&clearNodeCmd{nodeID: nodeID})
}

func (s *Service) submit(payload any) {
	done := make(chan struct{})
	switch cmd := payload.(type) {
	case *bindCmd:
		cmd.done = done
	case *unbindCmd:
		cmd.done = done
	case *clearNodeCmd:
		cmd.done = done
	}
	if !s.mailbox.Deliver(&actor.Message{Type: "registry.command", Payload: payload}) {
		return
	}
	select {
	case <-done:
	case <-s.loopDone:
	}
}
