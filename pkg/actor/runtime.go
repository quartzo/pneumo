package actor

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	envelopepb "pneumo/pkg/pb/envelope"
	"pneumo/pkg/transport"
)

const replyBit = uint64(1) << 63

// LocalEntry is the directory record for a mailbox hosted by this runtime.
type LocalEntry struct {
	ActorID   ActorID
	Name      string // well-known name; not part of the identity
	ActorType string
	State     State
	Mailbox   *Mailbox
	Sink      Sink // non-nil for a mailbox hosted behind an external session
}

func (e LocalEntry) deliver(msg *Message) bool {
	if e.Sink != nil {
		return e.Sink.Deliver(msg)
	}
	if e.Mailbox != nil {
		return e.Mailbox.Deliver(msg)
	}
	return false
}

// Runtime owns local mailboxes, allocates numeric ActorIDs, routes messages,
// validates the node Epoch on delivery and matches Ask replies. Well-known
// names live in a separate NameRegistry service.
type Runtime struct {
	nodeID  string
	epoch   uint64
	nextID  atomic.Uint64
	tr      transport.Transport
	metrics Metrics
	names   NameRegistry

	localMu sync.RWMutex
	local   map[ActorID]LocalEntry

	pendingMu sync.Mutex
	pending   map[uint64]*pendingCall

	monMu       sync.Mutex
	monitors    map[MonitorRef]monitorEntry
	byTarget    map[ActorID]map[MonitorRef]struct{}
	byObserver  map[ActorID]map[MonitorRef]struct{}
	nextMonitor atomic.Uint64
}

type pendingCall struct {
	correlationID string
	ch            chan askResult
}

type askResult struct {
	msg proto.Message
	err error
}

type deliveryMeta struct {
	sender        ActorID
	correlationID string
	replyTo       ActorID
}

// NewRuntime wires the transport callbacks to the runtime. The transport is
// started separately with Start. The node Epoch is fixed for this process
// lifetime; actor restarts allocate new numeric ActorIDs within the Epoch.
func NewRuntime(nodeID string, tr transport.Transport, metrics Metrics) *Runtime {
	if metrics == nil {
		metrics = NoopMetrics{}
	}
	r := &Runtime{
		nodeID:     nodeID,
		epoch:      randomEpochBase(),
		tr:         tr,
		metrics:    metrics,
		local:      make(map[ActorID]LocalEntry),
		pending:    make(map[uint64]*pendingCall),
		monitors:   make(map[MonitorRef]monitorEntry),
		byTarget:   make(map[ActorID]map[MonitorRef]struct{}),
		byObserver: make(map[ActorID]map[MonitorRef]struct{}),
	}
	if tr != nil {
		tr.SetCallbacks(transport.Callbacks{
			OnEnvelope: r.handleEnvelope,
			OnControl:  r.handleControl,
			OnPeerUp:   r.handlePeerUp,
			OnPeerDown: r.handlePeerDown,
		})
	}
	return r
}

func randomEpochBase() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return (uint64(time.Now().UnixNano()) << 16) | 1
	}
	v := binary.BigEndian.Uint64(b[:])
	// Keep the value positive and far from zero so fresh processes never
	// reuse the low Epochs of a previous incarnation.
	return (v & ((1 << 62) - 1)) | (1 << 61)
}

func (r *Runtime) NodeID() string { return r.nodeID }

// Epoch returns this node process incarnation (the Erlang-like creation).
func (r *Runtime) Epoch() uint64 { return r.epoch }

// NextActorID allocates the next never-reused numeric mailbox ID.
func (r *Runtime) NextActorID() ActorID {
	return ActorID(r.nextID.Add(1))
}

// SetNameRegistry installs the special registry service. It must be called
// before transport callbacks or actors start using names.
func (r *Runtime) SetNameRegistry(nr NameRegistry) { r.names = nr }

func (r *Runtime) HasNameRegistry() bool { return r.names != nil }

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

// NameTarget returns a target that resolves a well-known name at send time.
func (r *Runtime) NameTarget(name string) Target {
	return nameTarget{rt: r, name: name}
}

// Target wraps an immutable ActorRef as a send target.
func (r *Runtime) Target(ref ActorRef) Target {
	return fixedTarget{rt: r, ref: ref}
}

// LocalRef builds the immutable reference for a local actor incarnation.
func (r *Runtime) LocalRef(id ActorID) ActorRef {
	return ActorRef{NodeID: r.nodeID, Epoch: r.epoch, ActorID: id}
}

// NewMailbox creates a mailbox whose depth deltas feed the low-cardinality
// actor_type gauge.
func (r *Runtime) NewMailbox(actorType string, epoch uint64) *Mailbox {
	metrics := r.metrics
	nodeID := r.nodeID
	return NewMailbox(epoch, func(delta int) {
		metrics.MailboxDepthChanged(nodeID, actorType, delta)
	})
}

func (r *Runtime) LookupLocal(id ActorID) (LocalEntry, bool) {
	r.localMu.RLock()
	e, ok := r.local[id]
	r.localMu.RUnlock()
	return e, ok
}

// RegisterLocal publishes a new local incarnation before it initializes.
// The numeric ActorID is the identity; name is only a well-known alias.
func (r *Runtime) RegisterLocal(actorID ActorID, name, actorType string, mb *Mailbox, state State) {
	e := LocalEntry{ActorID: actorID, Name: name, ActorType: actorType, State: state, Mailbox: mb}
	r.localMu.Lock()
	r.local[e.ActorID] = e
	r.localMu.Unlock()
	r.broadcastRegister(e)
}

// RegisterHosted attaches a mailbox hosted by an external session under this
// node's ActorID namespace. Its ActorRef is a normal (node, epoch, id) ref, so
// any actor in the cluster can reach it through the normal routing.
func (r *Runtime) RegisterHosted(actorID ActorID, actorType string, sink Sink) {
	e := LocalEntry{ActorID: actorID, ActorType: actorType, State: StateRunning, Sink: sink}
	r.localMu.Lock()
	r.local[e.ActorID] = e
	r.localMu.Unlock()
	r.broadcastRegister(e)
}

// SetLocalState changes the published state. Entering running binds the
// well-known name; leaving running unbinds it before peers are notified.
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
	r.localMu.Unlock()

	ref := r.LocalRef(actorID)
	switch {
	case state == StateRunning && prev != StateRunning:
		if e.Name != "" && r.names != nil {
			r.names.BindLocal(e.Name, ref, e.ActorType)
		}
	case state != StateRunning && prev == StateRunning:
		if e.Name != "" && r.names != nil {
			r.names.UnbindLocal(e.Name, ref)
		}
	}
	r.broadcastRegister(e)
	return true
}

// RemoveLocal removes an incarnation, unbinds its well-known name and
// announces ActorDown. Messages already addressed to the old numeric ActorID
// find no directory entry.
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
	if e.Name != "" && r.names != nil {
		r.names.UnbindLocal(e.Name, ref)
	}
	if r.tr != nil {
		r.tr.BroadcastControl(&envelopepb.ControlMessage{Kind: &envelopepb.ControlMessage_ActorDown{
			ActorDown: &envelopepb.ActorDown{
				ActorId:   uint64(e.ActorID),
				ActorType: e.ActorType,
				NodeId:    r.nodeID,
				Epoch:     r.epoch,
				Reason:    reason,
				Name:      e.Name,
			},
		}})
	}
	for _, notification := range r.detachMonitors(actorID, ref, reason) {
		r.deliverMonitorDown(notification.observer, notification.down)
	}
	return e, true
}

func (r *Runtime) broadcastRegister(e LocalEntry) {
	if r.tr == nil {
		return
	}
	r.tr.BroadcastControl(&envelopepb.ControlMessage{Kind: &envelopepb.ControlMessage_ActorRegister{
		ActorRegister: &envelopepb.ActorRegister{
			ActorId:   uint64(e.ActorID),
			ActorType: e.ActorType,
			NodeId:    r.nodeID,
			Epoch:     r.epoch,
			State:     string(e.State),
			Name:      e.Name,
		},
	}})
}

func (r *Runtime) localEntries() []LocalEntry {
	r.localMu.RLock()
	out := make([]LocalEntry, 0, len(r.local))
	for _, e := range r.local {
		out = append(out, e)
	}
	r.localMu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ActorID < out[j].ActorID })
	return out
}

func (r *Runtime) handlePeerUp(peer string) {
	if r.names != nil {
		r.names.ClearNode(peer)
	}
	if r.tr == nil {
		return
	}
	for _, e := range r.localEntries() {
		r.tr.SendControl(peer, registerControl(e, r.nodeID, r.epoch))
	}
}

func (r *Runtime) handlePeerDown(peer string) {
	if r.names != nil {
		r.names.ClearNode(peer)
	}
}

func registerControl(e LocalEntry, nodeID string, epoch uint64) *envelopepb.ControlMessage {
	return &envelopepb.ControlMessage{Kind: &envelopepb.ControlMessage_ActorRegister{
		ActorRegister: &envelopepb.ActorRegister{
			ActorId:   uint64(e.ActorID),
			ActorType: e.ActorType,
			NodeId:    nodeID,
			Epoch:     epoch,
			State:     string(e.State),
			Name:      e.Name,
		},
	}}
}

func (r *Runtime) handleControl(peer string, msg *envelopepb.ControlMessage) {
	if msg == nil || peer == r.nodeID {
		return
	}
	switch kind := msg.Kind.(type) {
	case *envelopepb.ControlMessage_ActorRegister:
		reg := kind.ActorRegister
		if reg == nil || reg.NodeId != peer || reg.Name == "" || r.names == nil {
			return
		}
		state, ok := parseState(reg.State)
		if !ok {
			return
		}
		ref := ActorRef{NodeID: peer, Epoch: reg.Epoch, ActorID: ActorID(reg.ActorId)}
		if state == StateRunning {
			r.names.BindRemote(reg.Name, ref, reg.ActorType)
		} else {
			// starting/crashed registrations do not own the name; draining
			// releases it immediately so new lookups do not target it.
			r.names.UnbindRemote(reg.Name, ref)
		}
	case *envelopepb.ControlMessage_ActorDown:
		down := kind.ActorDown
		if down == nil || down.Name == "" || (down.NodeId != "" && down.NodeId != peer) || r.names == nil {
			return
		}
		ref := ActorRef{NodeID: peer, Epoch: down.Epoch, ActorID: ActorID(down.ActorId)}
		r.names.UnbindRemote(down.Name, ref)
	case *envelopepb.ControlMessage_Heartbeat:
		// Receiving any frame proves liveness; the QUIC idle timeout and
		// connection context handle actual failure detection.
	}
}

// Tell is fire-and-forget: it returns no status and never waits for the
// consumer, mailbox space, or the network. A name target is resolved to an
// immutable ActorRef first; a missing or stale target drops the message.
func Tell(target Target, msg proto.Message) {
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
	rt.dispatchRef(ref, msg, deliveryMeta{})
}

// Ask resolves target and waits for an application reply or for ctx to end.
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
	token := newReplyID()
	corr := newID("")
	call := &pendingCall{correlationID: corr, ch: make(chan askResult, 1)}

	rt.pendingMu.Lock()
	rt.pending[token] = call
	rt.pendingMu.Unlock()
	defer rt.removePending(token)

	rt.dispatchRef(ref, msg, deliveryMeta{
		sender:        SenderFromContext(ctx),
		correlationID: corr,
		replyTo:       ActorID(token),
	})

	select {
	case res := <-call.ch:
		return res.msg, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *Runtime) removePending(token uint64) {
	r.pendingMu.Lock()
	delete(r.pending, token)
	r.pendingMu.Unlock()
}

func (r *Runtime) dispatchRef(ref ActorRef, msg proto.Message, meta deliveryMeta) {
	msgType := string(proto.MessageName(msg))
	if msgType == "" {
		return
	}

	if ref.NodeID == r.nodeID {
		if ref.Epoch != r.epoch {
			return
		}
		entry, ok := r.LookupLocal(ref.ActorID)
		if !ok {
			return
		}
		entry.deliver(&Message{
			TargetActorID: ref.ActorID,
			TargetEpoch:   ref.Epoch,
			Type:          msgType,
			Payload:       msg,
			SenderID:      meta.sender,
			CorrelationID: meta.correlationID,
			ReplyTo:       meta.replyTo,
			ReplyNode:     r.nodeID,
		})
		r.metrics.TransportSent(r.nodeID, transport.ModeInMemory)
		return
	}

	if r.tr == nil {
		return
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return
	}
	env := &envelopepb.Envelope{
		TargetActorId:  uint64(ref.ActorID),
		TargetEpoch:    ref.Epoch,
		SenderActorId:  uint64(meta.sender),
		MsgType:        msgType,
		Payload:        payload,
		CorrelationId:  meta.correlationID,
		ReplyToActorId: uint64(meta.replyTo),
	}
	if r.tr.Send(ref.NodeID, env) {
		r.metrics.TransportSent(r.nodeID, r.tr.Mode())
	}
}

func (r *Runtime) handleEnvelope(peer string, env *envelopepb.Envelope) {
	if env == nil {
		return
	}
	if env.TargetActorId&replyBit != 0 {
		r.deliverReply(env, nil)
		return
	}
	if env.TargetEpoch != r.epoch {
		return
	}
	entry, ok := r.LookupLocal(ActorID(env.TargetActorId))
	if !ok {
		return
	}
	raw, err := decodePayload(env.MsgType, env.Payload)
	if err != nil {
		return
	}
	entry.deliver(&Message{
		TargetActorID: ActorID(env.TargetActorId),
		TargetEpoch:   env.TargetEpoch,
		Type:          env.MsgType,
		Payload:       raw,
		SenderID:      ActorID(env.SenderActorId),
		CorrelationID: env.CorrelationId,
		ReplyTo:       ActorID(env.ReplyToActorId),
		ReplyNode:     peer,
	})
}

// InjectHosted injects an envelope sent by an externally hosted actor. It
// accepts only local targets under this node's Epoch and overwrites the
// sender with the hosted ActorID registered by the gateway.
func (r *Runtime) InjectHosted(sender ActorID, env *envelopepb.Envelope) {
	if env == nil || env.TargetEpoch != r.epoch {
		return
	}
	env.SenderActorId = uint64(sender)
	r.handleEnvelope(r.nodeID, env)
}

// DecodePayload decodes a protobuf payload by its fully-qualified message
// name. It is used by external actor endpoints that share the wire protocol.
func DecodePayload(msgType string, payload []byte) (proto.Message, error) {
	return decodePayload(msgType, payload)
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

// SendReply routes a handler response back to the Ask caller. The response is
// an ordinary message; it carries no transport acknowledgement.
func (r *Runtime) SendReply(req *Message, resp proto.Message) {
	if req == nil || resp == nil || req.CorrelationID == "" || req.ReplyTo == 0 || req.ReplyNode == "" {
		return
	}
	msgType := string(proto.MessageName(resp))
	if msgType == "" {
		return
	}
	env := &envelopepb.Envelope{
		TargetActorId: uint64(req.ReplyTo),
		TargetEpoch:   0,
		SenderActorId: uint64(req.TargetActorID),
		MsgType:       msgType,
		CorrelationId: req.CorrelationID,
	}
	if req.ReplyNode == r.nodeID {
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
	r.tr.Send(req.ReplyNode, env)
}

func (r *Runtime) deliverReply(env *envelopepb.Envelope, decoded proto.Message) {
	token := env.TargetActorId
	r.pendingMu.Lock()
	call, ok := r.pending[token]
	if ok {
		if call.correlationID != env.CorrelationId {
			ok = false
		} else {
			delete(r.pending, token)
		}
	}
	r.pendingMu.Unlock()
	if !ok {
		return
	}

	if decoded == nil {
		var err error
		decoded, err = decodePayload(env.MsgType, env.Payload)
		if err != nil {
			call.ch <- askResult{err: err}
			return
		}
	}
	call.ch <- askResult{msg: decoded}
}

var idCounter atomic.Uint64

func newReplyID() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		v := binary.BigEndian.Uint64(b[:]) | replyBit
		if v != 0 {
			return v
		}
	}
	return replyBit | (uint64(time.Now().UnixNano())<<1 | idCounter.Add(1)&1)
}

func newID(prefix string) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return prefix + hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("%s%x-%x", prefix, time.Now().UnixNano(), idCounter.Add(1))
}
