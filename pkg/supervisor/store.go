package supervisor

import (
	"sort"
	"sync"

	"pneumo/pkg/actor"
)

// ActorView is the observability record of one actor incarnation. It is
// published by the supervisor actor that owns the child; it is never used to
// make supervision decisions.
type ActorView struct {
	ApplicationID string
	ActorID       actor.ActorID
	ActorName     string
	ActorType     string
	NodeID        string
	Epoch         uint64
	State         actor.State
	MailboxDepth  uint64
	Restarts      uint64
	SupervisorID  string
}

type viewRecord struct {
	view    ActorView
	mailbox *actor.Mailbox
}

type ViewStore struct {
	mu     sync.RWMutex
	actors map[actor.ActorID]*viewRecord
}

func NewViewStore() *ViewStore {
	return &ViewStore{actors: make(map[actor.ActorID]*viewRecord)}
}

func (s *ViewStore) Put(view ActorView, mailbox *actor.Mailbox) {
	s.mu.Lock()
	s.actors[view.ActorID] = &viewRecord{view: view, mailbox: mailbox}
	s.mu.Unlock()
}

func (s *ViewStore) SetState(id actor.ActorID, state actor.State) {
	s.mu.Lock()
	if rec, ok := s.actors[id]; ok {
		rec.view.State = state
	}
	s.mu.Unlock()
}

func (s *ViewStore) SetRestarts(id actor.ActorID, restarts uint64) {
	s.mu.Lock()
	if rec, ok := s.actors[id]; ok {
		rec.view.Restarts = restarts
	}
	s.mu.Unlock()
}

func (s *ViewStore) RemoveActor(id actor.ActorID) {
	s.mu.Lock()
	delete(s.actors, id)
	s.mu.Unlock()
}

// RemoveSupervisor removes all direct actor views owned by a supervisor.
func (s *ViewStore) RemoveSupervisor(supervisorID string) {
	s.mu.Lock()
	for id, rec := range s.actors {
		if rec.view.SupervisorID == supervisorID {
			delete(s.actors, id)
		}
	}
	s.mu.Unlock()
}

func (s *ViewStore) Actors() []ActorView {
	s.mu.RLock()
	views := make([]ActorView, 0, len(s.actors))
	for _, rec := range s.actors {
		view := rec.view
		if rec.mailbox != nil {
			if d := rec.mailbox.Depth(); d > 0 {
				view.MailboxDepth = uint64(d)
			}
		}
		views = append(views, view)
	}
	s.mu.RUnlock()
	sort.Slice(views, func(i, j int) bool {
		if views[i].ApplicationID != views[j].ApplicationID {
			return views[i].ApplicationID < views[j].ApplicationID
		}
		if views[i].SupervisorID != views[j].SupervisorID {
			return views[i].SupervisorID < views[j].SupervisorID
		}
		return views[i].ActorID < views[j].ActorID
	})
	return views
}
