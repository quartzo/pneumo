package tower

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	envelopepb "pneumo/pkg/pb/envelope"
	towerpb "pneumo/pkg/pb/tower"
	"pneumo/pkg/transport"
)

// The Tower control endpoint carries the same Envelope messages as actor
// communication. It has no RPC operations:
//
//   - the CLI opens a QUIC connection to tower_addr and one client->node
//     unidirectional stream of Envelopes;
//   - the node opens one node->client unidirectional stream, sends a
//     SessionWelcome bootstrap frame, then Envelopes addressed to actor
//     mailboxes hosted for that session;
//   - GetTreeRequest and WatchEventsRequest are normal messages delivered to
//     the Tower system actor's mailbox; replies and TowerEvents are Tell calls
//     to the requester/observer ActorRef.
const towerALPN = "pneumo-tower/1"

func towerQUICConfig() *quic.Config {
	return &quic.Config{
		HandshakeIdleTimeout:  3 * time.Second,
		MaxIdleTimeout:        30 * time.Second,
		KeepAlivePeriod:       5 * time.Second,
		MaxIncomingStreams:    1024,
		MaxIncomingUniStreams: 1024,
	}
}

// Run opens the Tower QUIC endpoint, boots the supervision tree and serves
// until ctx is canceled, then performs graceful shutdown.
func (t *Tower) Run(ctx context.Context) error {
	tlsConf, err := transport.SelfSignedServerTLS(t.cfg.NodeID, towerALPN)
	if err != nil {
		return err
	}
	ln, err := quic.ListenAddr(t.cfg.TowerAddr, tlsConf, towerQUICConfig())
	if err != nil {
		return fmt.Errorf("tower: listen %s: %w", t.cfg.TowerAddr, err)
	}
	go t.acceptControl(ctx, ln)

	if err := t.Boot(ctx); err != nil {
		t.Shutdown()
		_ = ln.Close()
		return err
	}
	<-ctx.Done()
	t.Shutdown()
	_ = ln.Close()
	return nil
}

func (t *Tower) acceptControl(ctx context.Context, ln *quic.Listener) {
	for {
		conn, err := ln.Accept(ctx)
		if err != nil {
			return
		}
		go t.serveControlConn(ctx, conn)
	}
}

// hostSession is the gateway-side Sink for one external observer actor. It
// has an unlimited outbound queue so actor Tell never waits for the session
// stream or the client.
type hostSession struct {
	t    *Tower
	conn *quic.Conn
	ref  actor.ActorRef
	ctx  context.Context
	stop context.CancelFunc
	wg   sync.WaitGroup

	mu     sync.Mutex
	queue  []*envelopepb.Envelope
	closed bool
	wake   chan struct{}
}

func (t *Tower) serveControlConn(ctx context.Context, conn *quic.Conn) {
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer conn.CloseWithError(0, "control session closed")

	// The node opens its sending stream first. The first frame bootstraps the
	// session; all later frames are normal actor envelopes.
	out, err := conn.OpenUniStreamSync(connCtx)
	if err != nil {
		return
	}
	actorID := t.rt.NextActorID()
	ref := actor.ActorRef{NodeID: t.cfg.NodeID, Epoch: t.rt.Epoch(), ActorID: actorID}
	welcome := &towerpb.SessionWelcome{
		NodeId:          t.cfg.NodeID,
		Epoch:           t.rt.Epoch(),
		TowerActorId:    uint64(t.apiID),
		ObserverActorId: uint64(actorID),
	}
	if !writeTowerProto(out, welcome) {
		return
	}

	s := &hostSession{t: t, conn: conn, ref: ref, ctx: connCtx, stop: cancel, wake: make(chan struct{}, 1)}
	t.rt.RegisterHosted(actorID, "observer", s)
	s.wg.Add(1)
	go s.writeLoop(out)
	defer func() {
		s.close()
		s.wg.Wait()
		t.rt.RemoveLocal(actorID, "session_closed")
		t.dropObserver(ref)
	}()

	in, err := conn.AcceptUniStream(connCtx)
	if err != nil {
		return
	}
	for {
		data, err := readTowerFrame(in)
		if err != nil {
			return
		}
		env := new(envelopepb.Envelope)
		if err := proto.Unmarshal(data, env); err != nil {
			continue
		}
		t.rt.InjectHosted(actorID, env)
	}
}

// Deliver implements actor.Sink. It serializes the delivery as an Envelope
// and appends it to the session's unlimited outbound queue.
func (s *hostSession) Deliver(msg *actor.Message) bool {
	if msg == nil {
		return false
	}
	payload, ok := msg.Payload.(proto.Message)
	if !ok {
		return false
	}
	raw, err := proto.Marshal(payload)
	if err != nil {
		return false
	}
	env := &envelopepb.Envelope{
		TargetActorId:  uint64(s.ref.ActorID),
		TargetEpoch:    s.ref.Epoch,
		SenderActorId:  uint64(msg.SenderID),
		MsgType:        msg.Type,
		Payload:        raw,
		CorrelationId:  msg.CorrelationID,
		ReplyToActorId: uint64(msg.ReplyTo),
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	s.queue = append(s.queue, env)
	s.mu.Unlock()
	s.signal()
	return true
}

func (s *hostSession) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *hostSession) next() (*envelopepb.Envelope, bool) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, false
		}
		if len(s.queue) > 0 {
			env := s.queue[0]
			s.queue[0] = nil
			s.queue = s.queue[1:]
			s.mu.Unlock()
			return env, true
		}
		s.mu.Unlock()
		select {
		case <-s.wake:
		case <-s.ctx.Done():
			return nil, false
		}
	}
}

func (s *hostSession) writeLoop(out *quic.SendStream) {
	defer s.wg.Done()
	for {
		env, ok := s.next()
		if !ok {
			return
		}
		if !writeTowerProto(out, env) {
			s.close()
			return
		}
	}
}

func (s *hostSession) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.queue = nil
	s.mu.Unlock()
	s.stop()
	_ = s.conn.CloseWithError(0, "control session closed")
	s.signal()
}

// ---- Client endpoint --------------------------------------------------------

// clientSession is the CLI-side actor endpoint. It has a real mailbox and
// loop for one observer actor hosted by the gateway node; it needs no UDP
// listener because the gateway sends messages on the connection the CLI
// opened.
type clientSession struct {
	conn    *quic.Conn
	out     *quic.SendStream
	ref     actor.ActorRef
	tower   actor.ActorRef
	mailbox *actor.Mailbox

	writeMu sync.Mutex

	loopCancel context.CancelFunc
	loopDone   chan struct{}
	closed     chan struct{}
	closeOnce  sync.Once
}

func dialTower(ctx context.Context, addr string) (*quic.Conn, error) {
	tlsConf := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{towerALPN},
		InsecureSkipVerify: true, //nolint:gosec // local Tower control endpoint; v0 encrypts but does not verify its self-signed certificate
	}
	conn, err := quic.DialAddr(ctx, addr, tlsConf, towerQUICConfig())
	if err != nil {
		return nil, fmt.Errorf("tower: dial %s: %w", addr, err)
	}
	return conn, nil
}

func newClientSession(ctx context.Context, addr string, onMessage func(*actor.Message)) (*clientSession, error) {
	conn, err := dialTower(ctx, addr)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = conn.CloseWithError(0, "client session setup failed")
		}
	}()

	out, err := conn.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	in, err := conn.AcceptUniStream(ctx)
	if err != nil {
		return nil, err
	}
	data, err := readTowerFrame(in)
	if err != nil {
		return nil, fmt.Errorf("tower: session welcome: %w", err)
	}
	welcome := new(towerpb.SessionWelcome)
	if err := proto.Unmarshal(data, welcome); err != nil {
		return nil, fmt.Errorf("tower: session welcome: %w", err)
	}

	ref := actor.ActorRef{
		NodeID:  welcome.GetNodeId(),
		Epoch:   welcome.GetEpoch(),
		ActorID: actor.ActorID(welcome.GetObserverActorId()),
	}
	towerRef := actor.ActorRef{
		NodeID:  welcome.GetNodeId(),
		Epoch:   welcome.GetEpoch(),
		ActorID: actor.ActorID(welcome.GetTowerActorId()),
	}
	mb := actor.NewMailbox(welcome.GetEpoch(), nil)
	loopCtx, loopCancel := context.WithCancel(context.Background())
	s := &clientSession{
		conn:       conn,
		out:        out,
		ref:        ref,
		tower:      towerRef,
		mailbox:    mb,
		loopCancel: loopCancel,
		loopDone:   make(chan struct{}),
		closed:     make(chan struct{}),
	}

	go func() {
		for {
			data, err := readTowerFrame(in)
			if err != nil {
				return
			}
			env := new(envelopepb.Envelope)
			if err := proto.Unmarshal(data, env); err != nil {
				continue
			}
			if env.TargetEpoch != ref.Epoch || actor.ActorID(env.TargetActorId) != ref.ActorID {
				continue
			}
			payload, err := actor.DecodePayload(env.MsgType, env.Payload)
			if err != nil {
				continue
			}
			mb.Deliver(&actor.Message{
				TargetActorID: actor.ActorID(env.TargetActorId),
				TargetEpoch:   env.TargetEpoch,
				Type:          env.MsgType,
				Payload:       payload,
				SenderID:      actor.ActorID(env.SenderActorId),
				CorrelationID: env.CorrelationId,
				ReplyTo:       actor.ActorID(env.ReplyToActorId),
				ReplyNode:     ref.NodeID,
			})
		}
	}()

	loop := &actor.Loop{
		ActorID:   ref.ActorID,
		ActorType: "observer",
		NodeID:    ref.NodeID,
		Mailbox:   mb,
		Handler: actor.HandlerFunc(func(_ context.Context, msg *actor.Message) (proto.Message, error) {
			onMessage(msg)
			return nil, nil
		}),
		Metrics: actor.NoopMetrics{},
	}
	go func() {
		defer close(s.loopDone)
		_ = loop.Run(loopCtx)
	}()

	// Canceling the caller context closes the session and therefore the
	// hosted actor, exactly like an actor endpoint going away.
	go func() {
		select {
		case <-ctx.Done():
			s.close()
		case <-s.closed:
		}
	}()

	ok = true
	return s, nil
}

func (s *clientSession) send(target actor.ActorRef, msg proto.Message) error {
	MT := string(proto.MessageName(msg))
	payload, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	env := &envelopepb.Envelope{
		TargetActorId: uint64(target.ActorID),
		TargetEpoch:   target.Epoch,
		SenderActorId: uint64(s.ref.ActorID),
		MsgType:       MT,
		Payload:       payload,
	}
	data, err := proto.Marshal(env)
	if err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return writeTowerFrame(s.out, data)
}

func (s *clientSession) close() {
	s.closeOnce.Do(func() {
		close(s.closed)
		_ = s.conn.CloseWithError(0, "client closed")
		s.loopCancel()
		s.mailbox.Close()
		<-s.loopDone
	})
}

// ---- Public actor-style operations -----------------------------------------

// GetTree sends a GetTreeRequest to the Tower system actor with this
// endpoint's observer ActorRef as reply_to, then waits for the matching
// GetTreeResponse message in its mailbox.
func GetTree(ctx context.Context, addr string) (*towerpb.GetTreeResponse, error) {
	correlationID := newCorrelationID()
	responses := make(chan *towerpb.GetTreeResponse, 1)
	sess, err := newClientSession(ctx, addr, func(msg *actor.Message) {
		if resp, ok := msg.Payload.(*towerpb.GetTreeResponse); ok && resp.GetCorrelationId() == correlationID {
			select {
			case responses <- resp:
			default:
			}
		}
	})
	if err != nil {
		return nil, err
	}
	defer sess.close()

	req := &towerpb.GetTreeRequest{
		ReplyTo:       actorAddressFromRef(sess.ref),
		CorrelationId: correlationID,
	}
	if err := sess.send(sess.tower, req); err != nil {
		return nil, fmt.Errorf("tower: GetTree request: %w", err)
	}
	select {
	case resp := <-responses:
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// WatchEvents asks the Tower actor to send TowerEvents to this endpoint's
// observer mailbox. There is no subscription stream: invoking handle is just
// this endpoint consuming messages from its own mailbox in order.
func WatchEvents(ctx context.Context, addr string, handle func(*towerpb.TowerEvent) error) error {
	events := make(chan *towerpb.TowerEvent)
	sess, err := newClientSession(ctx, addr, func(msg *actor.Message) {
		ev, ok := msg.Payload.(*towerpb.TowerEvent)
		if !ok {
			return
		}
		select {
		case events <- ev:
		case <-ctx.Done():
		}
	})
	if err != nil {
		return err
	}
	defer sess.close()

	req := &towerpb.WatchEventsRequest{Observer: actorAddressFromRef(sess.ref)}
	if err := sess.send(sess.tower, req); err != nil {
		return fmt.Errorf("tower: watch request: %w", err)
	}
	for {
		select {
		case ev := <-events:
			if err := handle(ev); err != nil {
				// Best-effort unwatch; session close also removes the observer.
				_ = sess.send(sess.tower, &towerpb.UnwatchEventsRequest{Observer: actorAddressFromRef(sess.ref)})
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func newCorrelationID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// ---- Framing ----------------------------------------------------------------

func writeTowerProto(w io.Writer, msg proto.Message) bool {
	data, err := proto.Marshal(msg)
	if err != nil {
		return false
	}
	return writeTowerFrame(w, data) == nil
}

func writeTowerFrame(w io.Writer, data []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(data)))
	if err := writeTowerAll(w, hdr[:]); err != nil {
		return err
	}
	return writeTowerAll(w, data)
}

func writeTowerAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func readTowerFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	data := make([]byte, binary.BigEndian.Uint32(hdr[:]))
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}
	return data, nil
}
