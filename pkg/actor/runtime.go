package actor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	envelopepb "pneumo/pkg/pb/envelope"
	registrypb "pneumo/pkg/pb/registry"
	"pneumo/pkg/transport"
)

// LocalEntry is the directory record for a mailbox hosted by this runtime.
type LocalEntry struct {
	ActorID   ActorID
	Names     map[string]struct{} // well-known aliases; not identity
	ActorType string
	State     State
	Mailbox   *Mailbox
}

func (e LocalEntry) deliver(msg *Message) bool {
	if e.Mailbox == nil {
		return false
	}
	return e.Mailbox.Deliver(msg)
}

// Runtime owns local mailboxes, allocates numeric ActorIDs, routes messages
// and matches Ask replies. ActorRef is (realm, node instance, actor ID):
// same-node deliveries use an in-memory fast path; other nodes in the same
// realm use the Redis Pub/Sub transport; names live in a node-local registry.
type Runtime struct {
	realm     uint64
	node      uint64
	nodeAlias string
	nextID    atomic.Uint64
	tr        transport.Transport
	metrics   Metrics
	names     NameRegistry

	localMu sync.RWMutex
	local   map[ActorID]LocalEntry
	system  map[ActorID]LocalEntry // realm system namespace (node instance 0)

	pendingMu sync.Mutex
	pending   map[string]*pendingCall

	monMu       sync.Mutex
	monitors    map[MonitorRef]monitorEntry
	byTarget    map[ActorID]map[MonitorRef]struct{}
	byObserver  map[ActorID]map[MonitorRef]struct{}
	nextMonitor atomic.Uint64
}

type pendingCall struct {
	ch chan askResult
}

type askResult struct {
	msg proto.Message
	err error
}

type deliveryMeta struct {
	sender        ActorID
	senderRef     ActorRef
	correlationID string
	replyTo       ActorRef
}

// NewRuntime wires the transport callbacks and subscribes this node's reply
// inbox. The transport must already be started. Node instance IDs are random
// per boot and ActorIDs are monotonic within that boot; system IDs 1 and 2 are
// reserved for the registry and the reply inbox.
func NewRuntime(realm, nodeInstance uint64, nodeAlias string, tr transport.Transport, metrics Metrics) *Runtime {
	if metrics == nil {
		metrics = NoopMetrics{}
	}
	r := &Runtime{
		realm:      realm,
		node:       nodeInstance,
		nodeAlias:  nodeAlias,
		tr:         tr,
		metrics:    metrics,
		local:      make(map[ActorID]LocalEntry),
		system:     make(map[ActorID]LocalEntry),
		pending:    make(map[string]*pendingCall),
		monitors:   make(map[MonitorRef]monitorEntry),
		byTarget:   make(map[ActorID]map[MonitorRef]struct{}),
		byObserver: make(map[ActorID]map[MonitorRef]struct{}),
	}
	r.nextID.Store(uint64(SystemDirectoryActorID))
	if tr != nil {
		tr.SetCallbacks(transport.Callbacks{OnEnvelope: r.handleEnvelope})
		_ = tr.Subscribe(r.actorAddress(SystemReplyActorID))
	}
	return r
}

func (r *Runtime) Realm() uint64        { return r.realm }
func (r *Runtime) NodeInstance() uint64 { return r.node }
func (r *Runtime) NodeID() string       { return r.nodeAlias }
func (r *Runtime) Epoch() uint64        { return r.node } // compatibility alias for node instance

// NextActorID allocates the next never-reused numeric mailbox ID.
func (r *Runtime) NextActorID() ActorID {
	return ActorID(r.nextID.Add(1))
}

func (r *Runtime) SetNameRegistry(nr NameRegistry) { r.names = nr }
func (r *Runtime) HasNameRegistry() bool           { return r.names != nil }

func (r *Runtime) ResolveName(name string) (ActorRef, bool) {
	if r.names == nil {
		return ActorRef{}, false
	}
	return r.names.Resolve(name)
}

func (r *Runtime) NamesChanged() <-chan struct{} {
	if r.names == nil {
		return nil
	}
	return r.names.Changed()
}

// NameTarget returns a target that resolves a local well-known name at send.
func (r *Runtime) NameTarget(name string) Target { return nameTarget{rt: r, name: name} }

// RemoteNameTarget returns a node-qualified name target. Resolution asks the
// owner node's local registry on demand; nothing is replicated or cached.
func (r *Runtime) RemoteNameTarget(nodeAlias, name string) Target {
	return remoteNameTarget{rt: r, nodeAlias: nodeAlias, name: name}
}

// Target wraps an immutable ActorRef as a send target.
func (r *Runtime) Target(ref ActorRef) Target { return fixedTarget{rt: r, ref: ref} }

func (r *Runtime) LocalRef(id ActorID) ActorRef {
	return ActorRef{Realm: r.realm, Node: r.node, ActorID: id}
}

// SystemRef returns a realm-level system mailbox address (node instance 0).
func (r *Runtime) SystemRef(id ActorID) ActorRef {
	return ActorRef{Realm: r.realm, Node: 0, ActorID: id}
}

// RegisterSystemLocal hosts a realm-level system actor at (realm, 0, actorID).
// Only one runtime per realm may own a given system ActorID.
func (r *Runtime) RegisterSystemLocal(actorID ActorID, name, actorType string, mb *Mailbox) {
	names := make(map[string]struct{})
	if name != "" {
		names[name] = struct{}{}
	}
	e := LocalEntry{ActorID: actorID, Names: names, ActorType: actorType, State: StateRunning, Mailbox: mb}
	r.localMu.Lock()
	r.system[actorID] = e
	r.localMu.Unlock()
	ref := r.SystemRef(actorID)
	if r.tr != nil {
		_ = r.tr.Subscribe(refToProto(ref))
	}
	if name != "" && r.names != nil {
		r.names.BindLocal(name, ref, actorType)
	}
}

func (r *Runtime) RemoveSystemLocal(actorID ActorID) {
	r.localMu.Lock()
	e, ok := r.system[actorID]
	if ok {
		delete(r.system, actorID)
	}
	r.localMu.Unlock()
	if !ok {
		return
	}
	ref := r.SystemRef(actorID)
	if r.names != nil {
		for name := range e.Names {
			r.names.UnbindLocal(name, ref)
		}
	}
	if r.tr != nil {
		r.tr.Unsubscribe(refToProto(ref))
	}
}

func (r *Runtime) LookupSystemLocal(id ActorID) (LocalEntry, bool) {
	r.localMu.RLock()
	e, ok := r.system[id]
	r.localMu.RUnlock()
	return e, ok
}

// SystemDirectoryRef returns the well-known discovery directory mailbox of a
// realm: (realm, 0, SystemDirectoryActorID).
func SystemDirectoryRef(realm uint64) ActorRef {
	return ActorRef{Realm: realm, Node: 0, ActorID: SystemDirectoryActorID}
}

// SystemControllerRef returns the well-known Tower controller mailbox of a
// realm: (realm, 0, SystemTowerControllerActorID).
func SystemControllerRef(realm uint64) ActorRef {
	return ActorRef{Realm: realm, Node: 0, ActorID: SystemTowerControllerActorID}
}

func (r *Runtime) localAddress(id ActorID) *envelopepb.ActorAddress {
	return &envelopepb.ActorAddress{Realm: r.realm, Node: r.node, Actor: uint64(id)}
}

func (r *Runtime) actorAddress(id ActorID) *envelopepb.ActorAddress { return r.localAddress(id) }

// NewMailbox creates an unbounded mailbox whose depth deltas feed the
// low-cardinality actor_type gauge.
func (r *Runtime) NewMailbox(actorType string, _ uint64) *Mailbox {
	metrics := r.metrics
	nodeID := r.nodeAlias
	return NewMailbox(r.node, func(delta int) {
		metrics.MailboxDepthChanged(nodeID, actorType, delta)
	})
}

func (r *Runtime) LookupLocal(id ActorID) (LocalEntry, bool) {
	r.localMu.RLock()
	e, ok := r.local[id]
	r.localMu.RUnlock()
	return e, ok
}

// RegisterLocal publishes a local incarnation and subscribes its numeric
// mailbox channel on the Redis realm.
func (r *Runtime) RegisterLocal(actorID ActorID, name, actorType string, mb *Mailbox, state State) {
	names := make(map[string]struct{})
	if name != "" {
		names[name] = struct{}{}
	}
	e := LocalEntry{ActorID: actorID, Names: names, ActorType: actorType, State: state, Mailbox: mb}
	r.localMu.Lock()
	r.local[actorID] = e
	r.localMu.Unlock()
	if r.tr != nil {
		_ = r.tr.Subscribe(r.localAddress(actorID))
	}
}

// SetLocalState changes the published state and binds/unbinds the local name.
func (r *Runtime) SetLocalState(actorID ActorID, state State) bool {
	r.localMu.Lock()
	e, ok := r.local[actorID]
	if !ok {
		r.localMu.Unlock()
		return false
	}
	prev := e.State
	e.State = state
	r.local[actorID] = e
	names := make([]string, 0, len(e.Names))
	for name := range e.Names {
		names = append(names, name)
	}
	r.localMu.Unlock()

	ref := r.LocalRef(actorID)
	switch {
	case state == StateRunning && prev != StateRunning:
		if r.names != nil {
			for _, name := range names {
				r.names.BindLocal(name, ref, e.ActorType)
			}
		}
	case state != StateRunning && prev == StateRunning:
		if r.names != nil {
			for _, name := range names {
				r.names.UnbindLocal(name, ref)
			}
		}
	}
	return true
}

// BindName registers an additional well-known name for a local actor. The
// registry supports any number of names pointing to the same mailbox.
func (r *Runtime) BindName(actorID ActorID, name string) bool {
	if name == "" {
		return false
	}
	r.localMu.Lock()
	e, ok := r.local[actorID]
	if !ok {
		r.localMu.Unlock()
		return false
	}
	if e.Names == nil {
		e.Names = make(map[string]struct{})
	}
	e.Names[name] = struct{}{}
	r.local[actorID] = e
	running := e.State == StateRunning
	actorType := e.ActorType
	r.localMu.Unlock()
	if running && r.names != nil {
		r.names.BindLocal(name, r.LocalRef(actorID), actorType)
	}
	return true
}

// UnbindName removes one well-known name from a local actor.
func (r *Runtime) UnbindName(actorID ActorID, name string) bool {
	r.localMu.Lock()
	e, ok := r.local[actorID]
	if !ok {
		r.localMu.Unlock()
		return false
	}
	if _, exists := e.Names[name]; !exists {
		r.localMu.Unlock()
		return false
	}
	delete(e.Names, name)
	r.local[actorID] = e
	r.localMu.Unlock()
	if r.names != nil {
		r.names.UnbindLocal(name, r.LocalRef(actorID))
	}
	return true
}

// RemoveLocal removes an incarnation, unsubscribes its mailbox channel,
// unbinds its local name, and notifies local monitors.
func (r *Runtime) RemoveLocal(actorID ActorID, reason string) (LocalEntry, bool) {
	r.localMu.Lock()
	e, ok := r.local[actorID]
	if ok {
		delete(r.local, actorID)
	}
	r.localMu.Unlock()
	if !ok {
		return LocalEntry{}, false
	}
	ref := r.LocalRef(actorID)
	if r.names != nil {
		for name := range e.Names {
			r.names.UnbindLocal(name, ref)
		}
	}
	if r.tr != nil {
		r.tr.Unsubscribe(r.localAddress(actorID))
	}
	for _, notification := range r.detachMonitors(actorID, ref, reason) {
		r.deliverMonitorDown(notification.observer, notification.down)
	}
	return e, true
}

// Tell is fire-and-forget: it returns no status and never waits for the
// consumer, mailbox space, or Redis.
func Tell(target Target, msg proto.Message) {
	TellFrom(0, target, msg)
}

// TellFrom is Tell with an explicit sender ActorID so the transport can assign
// the envelope to the directed actor-pair publish queue.
func TellFrom(sender ActorID, target Target, msg proto.Message) {
	if target == nil || msg == nil {
		return
	}
	rt := target.runtime()
	if rt == nil {
		return
	}
	ref, ok := target.Resolve()
	if !ok {
		return
	}
	rt.dispatchRef(ref, msg, deliveryMeta{sender: sender})
}

// TellAs is Tell with a complete sender ActorRef (used by realm system actors
// whose address is in the node-instance-0 namespace).
func TellAs(sender ActorRef, target Target, msg proto.Message) {
	if target == nil || msg == nil || sender.IsZero() {
		return
	}
	rt := target.runtime()
	if rt == nil {
		return
	}
	ref, ok := target.Resolve()
	if !ok {
		return
	}
	rt.dispatchRef(ref, msg, deliveryMeta{senderRef: sender})
}

// InternRoute asks the transport to add a remote realm Redis URL to its
// append-only route table.
func (r *Runtime) InternRoute(rawURL string) error {
	if r.tr == nil {
		return fmt.Errorf("actor: no transport")
	}
	return r.tr.InternRoute(rawURL)
}

// Ask sends a request and waits for an application response or ctx timeout.
// Replies go to this node's reply inbox and are matched by correlation ID.
func Ask(ctx context.Context, target Target, msg proto.Message) (proto.Message, error) {
	if target == nil {
		return nil, fmt.Errorf("actor: nil target")
	}
	rt := target.runtime()
	if rt == nil {
		return nil, fmt.Errorf("actor: target is not bound to a runtime")
	}
	ref, ok := target.Resolve()
	if !ok {
		return nil, fmt.Errorf("actor: name not bound")
	}
	corr := newID("")
	if corr == "" {
		return nil, fmt.Errorf("actor: could not generate correlation id")
	}
	call := &pendingCall{ch: make(chan askResult, 1)}
	rt.pendingMu.Lock()
	rt.pending[corr] = call
	rt.pendingMu.Unlock()
	defer rt.removePending(corr)

	replyTo := ActorRef{Realm: rt.realm, Node: rt.node, ActorID: SystemReplyActorID}
	rt.dispatchRef(ref, msg, deliveryMeta{
		sender:        SenderFromContext(ctx),
		correlationID: corr,
		replyTo:       replyTo,
	})
	select {
	case res := <-call.ch:
		return res.msg, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *Runtime) removePending(corr string) {
	r.pendingMu.Lock()
	delete(r.pending, corr)
	r.pendingMu.Unlock()
}

func (r *Runtime) dispatchRef(ref ActorRef, msg proto.Message, meta deliveryMeta) {
	msgType := string(proto.MessageName(msg))
	if msgType == "" {
		return
	}
	if ref.Realm == r.realm {
		var entry LocalEntry
		var ok bool
		local := false
		switch {
		case ref.Node == r.node:
			entry, ok = r.LookupLocal(ref.ActorID)
			local = true
			if !ok {
				return // same-node delivery never falls back to Redis
			}
		case ref.Node == 0:
			// Realm system mailboxes are only local if this runtime hosts that
			// system actor (normally the Tower daemon). Worker/admin runtimes
			// must route them through Redis.
			entry, ok = r.LookupSystemLocal(ref.ActorID)
			local = ok
		}
		if local {
			sender := meta.senderRef
			if sender.IsZero() && meta.sender != 0 {
				sender = r.LocalRef(meta.sender)
			}
			entry.deliver(&Message{
				Target:        ref,
				Type:          msgType,
				Payload:       msg,
				Sender:        sender,
				CorrelationID: meta.correlationID,
				ReplyTo:       meta.replyTo,
			})
			r.metrics.TransportSent(r.nodeAlias, transport.ModeInMemory)
			return
		}
	}
	if r.tr == nil {
		return
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return
	}
	env := &envelopepb.Envelope{
		Target:        refToProto(ref),
		MsgType:       msgType,
		Payload:       payload,
		CorrelationId: meta.correlationID,
	}
	if !meta.senderRef.IsZero() {
		env.Sender = refToProto(meta.senderRef)
	} else if meta.sender != 0 {
		env.Sender = refToProto(r.LocalRef(meta.sender))
	}
	if !meta.replyTo.IsZero() {
		env.ReplyTo = refToProto(meta.replyTo)
	}
	if r.tr.Send(env) {
		r.metrics.TransportSent(r.nodeAlias, r.tr.Mode())
	}
}

func refToProto(ref ActorRef) *envelopepb.ActorAddress {
	if ref.IsZero() {
		return nil
	}
	return &envelopepb.ActorAddress{Realm: ref.Realm, Node: ref.Node, Actor: uint64(ref.ActorID)}
}

func refFromProto(a *envelopepb.ActorAddress) ActorRef {
	if a == nil {
		return ActorRef{}
	}
	return ActorRef{Realm: a.GetRealm(), Node: a.GetNode(), ActorID: ActorID(a.GetActor())}
}

func (r *Runtime) handleEnvelope(env *envelopepb.Envelope) {
	if env == nil {
		return
	}
	target := refFromProto(env.GetTarget())
	if target.Realm != r.realm {
		return
	}
	if target.Node == r.node && target.ActorID == SystemReplyActorID {
		r.deliverReply(env, nil)
		return
	}
	var entry LocalEntry
	var ok bool
	switch target.Node {
	case r.node:
		entry, ok = r.LookupLocal(target.ActorID)
	case 0:
		entry, ok = r.LookupSystemLocal(target.ActorID)
	default:
		return
	}
	if !ok {
		return
	}
	raw, err := decodePayload(env.GetMsgType(), env.GetPayload())
	if err != nil {
		return
	}
	entry.deliver(&Message{
		Target:        target,
		Type:          env.GetMsgType(),
		Payload:       raw,
		Sender:        refFromProto(env.GetSender()),
		CorrelationID: env.GetCorrelationId(),
		ReplyTo:       refFromProto(env.GetReplyTo()),
	})
}

func decodePayload(msgType string, payload []byte) (proto.Message, error) {
	mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(msgType))
	if err != nil {
		return nil, err
	}
	msg := mt.New().Interface()
	if err := proto.Unmarshal(payload, msg); err != nil {
		return nil, err
	}
	return msg, nil
}

// SendReply routes a handler response to the request's reply address. A local
// reply inbox resolves the pending Ask directly; a remote reply is published
// as an ordinary envelope.
func (r *Runtime) SendReply(req *Message, resp proto.Message) {
	if req == nil || resp == nil || req.CorrelationID == "" || req.ReplyTo.IsZero() {
		return
	}
	msgType := string(proto.MessageName(resp))
	if msgType == "" {
		return
	}
	env := &envelopepb.Envelope{
		Target:        refToProto(req.ReplyTo),
		Sender:        refToProto(req.Target),
		MsgType:       msgType,
		CorrelationId: req.CorrelationID,
	}
	if req.ReplyTo.Realm == r.realm && req.ReplyTo.Node == r.node && req.ReplyTo.ActorID == SystemReplyActorID {
		r.deliverReply(env, resp)
		return
	}
	if r.tr == nil {
		return
	}
	payload, err := proto.Marshal(resp)
	if err != nil {
		return
	}
	env.Payload = payload
	r.tr.Send(env)
}

func (r *Runtime) deliverReply(env *envelopepb.Envelope, decoded proto.Message) {
	corr := env.GetCorrelationId()
	r.pendingMu.Lock()
	call, ok := r.pending[corr]
	if ok {
		delete(r.pending, corr)
	}
	r.pendingMu.Unlock()
	if !ok {
		return
	}
	if decoded == nil {
		var err error
		decoded, err = decodePayload(env.GetMsgType(), env.GetPayload())
		if err != nil {
			call.ch <- askResult{err: err}
			return
		}
	}
	call.ch <- askResult{msg: decoded}
}

// WaitLocalName waits until a name is bound in this node's local registry.
func (r *Runtime) WaitLocalName(ctx context.Context, name string) error {
	for {
		changed := r.NamesChanged()
		if _, ok := r.ResolveName(name); ok {
			return nil
		}
		if changed == nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
			continue
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (r *Runtime) lookupRemoteName(ctx context.Context, nodeAlias, name string) (ActorRef, error) {
	if r.tr == nil {
		return ActorRef{}, fmt.Errorf("actor: no transport for remote lookup")
	}
	nodeRealm, nodeInstance, err := r.tr.ResolveNode(ctx, nodeAlias)
	if err != nil {
		return ActorRef{}, err
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	registryRef := ActorRef{Realm: nodeRealm, Node: nodeInstance, ActorID: SystemRegistryActorID}
	msg, err := Ask(lookupCtx, r.Target(registryRef), &registrypb.LookupNameRequest{Name: name})
	if err != nil {
		return ActorRef{}, err
	}
	resp, ok := msg.(*registrypb.LookupNameResponse)
	if !ok {
		return ActorRef{}, fmt.Errorf("actor: unexpected lookup response %T", msg)
	}
	if !resp.GetFound() || resp.GetRealm() != nodeRealm || resp.GetNode() != nodeInstance || resp.GetActor() == 0 {
		return ActorRef{}, fmt.Errorf("actor: name %q not found on node %s", name, nodeAlias)
	}
	return ActorRef{Realm: resp.GetRealm(), Node: resp.GetNode(), ActorID: ActorID(resp.GetActor())}, nil
}

// WaitRemoteName repeatedly asks the owner node's registry until the name is
// found or ctx ends.
func (r *Runtime) WaitRemoteName(ctx context.Context, nodeAlias, name string) error {
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		_, err := r.lookupRemoteName(attemptCtx, nodeAlias, name)
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// ResolveTarget resolves a target for one send. Local names and fixed refs
// resolve immediately; remote names perform a direct registry lookup on the
// owner node. The returned target is fixed and bound to the same runtime.
func ResolveTarget(ctx context.Context, target Target) (Target, bool) {
	if target == nil {
		return nil, false
	}
	rt := target.runtime()
	if rt == nil {
		return nil, false
	}
	if rc, ok := target.(interface {
		resolveContext(context.Context) (ActorRef, bool)
	}); ok {
		ref, ok := rc.resolveContext(ctx)
		if !ok {
			return nil, false
		}
		return fixedTarget{rt: rt, ref: ref}, true
	}
	ref, ok := target.Resolve()
	if !ok {
		return nil, false
	}
	return fixedTarget{rt: rt, ref: ref}, true
}

var idCounter atomic.Uint64

func newID(prefix string) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return prefix + hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("%s%x-%x", prefix, time.Now().UnixNano(), idCounter.Add(1))
}
