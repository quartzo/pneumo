package transport

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"

	envelopepb "pneumo/pkg/pb/envelope"
)

const (
	streamControl  byte = 1
	streamEnvelope byte = 2
)

// QUICConfig configures the node-to-node transport. Peers maps node IDs to
// listen addresses; peers should list each other symmetrically.
type QUICConfig struct {
	NodeID     string
	ListenAddr string
	Peers      map[string]string
	TLS        TLSFiles
	Logger     *slog.Logger
}

// QUIC multiplexes actor envelopes over one QUIC connection per peer. Control
// messages use a persistent dedicated stream; each envelope uses its own
// unidirectional stream. Sending appends to an unbounded per-session queue;
// only the session writer ever waits on QUIC flow control.
type QUIC struct {
	nodeID     string
	listenAddr string
	peers      map[string]string
	serverTLS  *tls.Config
	clientTLS  *tls.Config
	logger     *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	ln     *quic.Listener
	wg     sync.WaitGroup

	mu       sync.Mutex
	sessions map[string]*session

	cbMu sync.RWMutex
	cb   Callbacks

	closeOnce sync.Once
	closeErr  error
}

func NewQUIC(cfg QUICConfig) (*QUIC, error) {
	if cfg.NodeID == "" {
		return nil, fmt.Errorf("transport: node ID is required")
	}
	serverTLS, clientTLS, err := buildTLS(cfg.NodeID, cfg.TLS)
	if err != nil {
		return nil, err
	}
	peers := make(map[string]string, len(cfg.Peers))
	for id, addr := range cfg.Peers {
		if id == cfg.NodeID {
			continue
		}
		peers[id] = addr
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &QUIC{
		nodeID:     cfg.NodeID,
		listenAddr: cfg.ListenAddr,
		peers:      peers,
		serverTLS:  serverTLS,
		clientTLS:  clientTLS,
		logger:     logger,
		sessions:   make(map[string]*session),
	}, nil
}

func (q *QUIC) Mode() string { return ModeQUIC }

func (q *QUIC) SetCallbacks(cb Callbacks) {
	q.cbMu.Lock()
	q.cb = cb
	q.cbMu.Unlock()
}

func (q *QUIC) callbacks() Callbacks {
	q.cbMu.RLock()
	defer q.cbMu.RUnlock()
	return q.cb
}

func quicParams() *quic.Config {
	return &quic.Config{
		HandshakeIdleTimeout:  5 * time.Second,
		MaxIdleTimeout:        10 * time.Second,
		KeepAlivePeriod:       2 * time.Second,
		MaxIncomingUniStreams: 10000,
	}
}

func (q *QUIC) Start(ctx context.Context) error {
	q.mu.Lock()
	if q.cancel != nil {
		q.mu.Unlock()
		return fmt.Errorf("transport: already started")
	}
	q.ctx, q.cancel = context.WithCancel(ctx)
	runCtx := q.ctx
	q.mu.Unlock()

	// An empty listen address creates a dial-only client endpoint (used by the
	// ephemeral CLI node). It has no UDP listener; it uses the connection it
	// dials to both send and receive actor envelopes.
	if q.listenAddr != "" {
		ln, err := quic.ListenAddr(q.listenAddr, q.serverTLS, quicParams())
		if err != nil {
			return fmt.Errorf("transport: listen %s: %w", q.listenAddr, err)
		}
		q.mu.Lock()
		q.ln = ln
		q.mu.Unlock()

		q.wg.Add(1)
		go q.acceptLoop(runCtx, ln)
	}
	for peer, addr := range q.peers {
		// Only the lexicographically smaller node dials. Both sides list each
		// other in peers, so this removes simultaneous-dial churn: the larger
		// node only accepts and the connection direction is deterministic.
		if q.nodeID < peer {
			q.wg.Add(1)
			go q.dialLoop(runCtx, peer, addr)
		}
	}
	return nil
}

// Dial opens a connection to addr and adopts the server node, discovered from
// its certificate CN, as a peer. It is used by client-only endpoints that are
// not listed in the server's static peer configuration. The server accepts
// the connection on its normal actor transport listener and can send replies
// and messages back over the same QUIC connection.
func (q *QUIC) Dial(ctx context.Context, addr string) (string, error) {
	q.mu.Lock()
	started := q.cancel != nil
	q.mu.Unlock()
	if !started {
		return "", fmt.Errorf("transport: not started")
	}
	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tlsConf := q.clientTLS.Clone()
	tlsConf.InsecureSkipVerify = true // discovery of the local node identity from its certificate CN
	conn, err := quic.DialAddr(dialCtx, addr, tlsConf, quicParams())
	if err != nil {
		return "", fmt.Errorf("transport: dial %s: %w", addr, err)
	}
	state := conn.ConnectionState()
	if len(state.TLS.PeerCertificates) == 0 {
		_ = conn.CloseWithError(1, "server certificate required")
		return "", fmt.Errorf("transport: dial %s: server certificate missing", addr)
	}
	peer := state.TLS.PeerCertificates[0].Subject.CommonName
	if peer == "" || peer == q.nodeID {
		_ = conn.CloseWithError(1, "invalid peer identity")
		return "", fmt.Errorf("transport: dial %s: invalid peer identity %q", addr, peer)
	}
	if !q.installSession(peer, conn, true) {
		return "", fmt.Errorf("transport: dial %s: session not installed", addr)
	}
	return peer, nil
}

func (q *QUIC) acceptLoop(ctx context.Context, ln *quic.Listener) {
	defer q.wg.Done()
	for {
		conn, err := ln.Accept(ctx)
		if err != nil {
			return
		}
		q.wg.Add(1)
		go func() {
			defer q.wg.Done()
			q.handleIncoming(ctx, conn)
		}()
	}
}

func (q *QUIC) handleIncoming(ctx context.Context, conn *quic.Conn) {
	select {
	case <-conn.HandshakeComplete():
	case <-ctx.Done():
		_ = conn.CloseWithError(0, "shutdown")
		return
	}
	state := conn.ConnectionState()
	if len(state.TLS.PeerCertificates) == 0 {
		_ = conn.CloseWithError(1, "client certificate required")
		return
	}
	peer := state.TLS.PeerCertificates[0].Subject.CommonName
	if peer == "" || peer == q.nodeID {
		_ = conn.CloseWithError(1, "invalid peer identity")
		return
	}
	// Unknown CNs are accepted as ephemeral actor-endpoint peers (for example
	// a CLI node). Static peers are still used for outbound cluster dialing.
	q.installSession(peer, conn, false)
}

func (q *QUIC) dialLoop(ctx context.Context, peer, addr string) {
	defer q.wg.Done()
	for {
		if ctx.Err() != nil {
			return
		}
		if !q.hasSession(peer) {
			dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			tlsConf := q.clientTLS.Clone()
			tlsConf.ServerName = peer
			conn, err := quic.DialAddr(dialCtx, addr, tlsConf, quicParams())
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					q.logger.Debug("quic dial failed", "peer", peer, "addr", addr, "err", err)
				}
			} else {
				q.installSession(peer, conn, true)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (q *QUIC) hasSession(peer string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.sessions[peer]
	return s != nil && !s.isClosed()
}

// installSession deduplicates simultaneous dials deterministically: both
// nodes prefer the connection initiated by the lexicographically smaller node.
func (q *QUIC) installSession(peer string, conn *quic.Conn, initiatedLocally bool) bool {
	s := newSession(q, peer, conn)
	s.preferred = (q.nodeID < peer && initiatedLocally) || (q.nodeID > peer && !initiatedLocally)

	q.mu.Lock()
	old := q.sessions[peer]
	if old != nil && !old.isClosed() {
		if old.preferred || !s.preferred {
			q.mu.Unlock()
			_ = conn.CloseWithError(0, "duplicate session")
			return false
		}
	}
	q.sessions[peer] = s
	q.mu.Unlock()

	if old != nil {
		old.close()
	}
	// Announce the session before its readers start. OnPeerUp clears stale
	// replicas and queues this node's registrations; no control message from
	// the peer can race with that clear because reads begin only in s.start.
	if cb := q.callbacks(); cb.OnPeerUp != nil {
		cb.OnPeerUp(peer)
	}
	s.start()
	return true
}

func (q *QUIC) session(peer string) *session {
	q.mu.Lock()
	s := q.sessions[peer]
	q.mu.Unlock()
	return s
}

// Send never waits for the network. It returns false only when there is no
// active session for the peer; otherwise the envelope is queued without limit.
func (q *QUIC) Send(nodeID string, env *envelopepb.Envelope) bool {
	s := q.session(nodeID)
	if s == nil {
		return false
	}
	return s.enqueueData(env)
}

func (q *QUIC) SendControl(nodeID string, msg *envelopepb.ControlMessage) bool {
	s := q.session(nodeID)
	if s == nil {
		return false
	}
	return s.enqueueControl(msg)
}

func (q *QUIC) BroadcastControl(msg *envelopepb.ControlMessage) {
	q.mu.Lock()
	peers := make([]string, 0, len(q.sessions))
	for peer, s := range q.sessions {
		if !s.isClosed() {
			peers = append(peers, peer)
		}
	}
	q.mu.Unlock()
	for _, peer := range peers {
		q.SendControl(peer, msg)
	}
}

func (q *QUIC) Close() error {
	q.closeOnce.Do(func() {
		q.mu.Lock()
		cancel := q.cancel
		ln := q.ln
		sessions := make([]*session, 0, len(q.sessions))
		for _, s := range q.sessions {
			sessions = append(sessions, s)
		}
		q.sessions = make(map[string]*session)
		q.mu.Unlock()

		if cancel != nil {
			cancel()
		}
		if ln != nil {
			q.closeErr = ln.Close()
		}
		for _, s := range sessions {
			s.close()
		}
		q.wg.Wait()
	})
	return q.closeErr
}

// session is one QUIC connection to a peer with two independent unlimited
// outbound queues. A slow control stream therefore cannot delay data and the
// QUIC flow-control window never reaches Tell.
type session struct {
	q         *QUIC
	peer      string
	conn      *quic.Conn
	ctx       context.Context
	cancel    context.CancelFunc
	preferred bool

	mu        sync.Mutex
	dataQ     []*envelopepb.Envelope
	controlQ  []*envelopepb.ControlMessage
	dataWake  chan struct{}
	ctrlWake  chan struct{}
	closed    bool
	closeOnce sync.Once
}

func newSession(q *QUIC, peer string, conn *quic.Conn) *session {
	ctx, cancel := context.WithCancel(q.ctx)
	return &session{
		q:        q,
		peer:     peer,
		conn:     conn,
		ctx:      ctx,
		cancel:   cancel,
		dataWake: make(chan struct{}, 1),
		ctrlWake: make(chan struct{}, 1),
	}
}

func (s *session) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *session) start() {
	s.q.wg.Add(5)
	go s.readLoop()
	go s.dataWriter()
	go s.controlWriter()
	go s.heartbeatLoop()
	go s.watch()
}

func (s *session) enqueueData(env *envelopepb.Envelope) bool {
	if env == nil {
		return false
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	s.dataQ = append(s.dataQ, env)
	s.mu.Unlock()
	select {
	case s.dataWake <- struct{}{}:
	default:
	}
	return true
}

func (s *session) enqueueControl(msg *envelopepb.ControlMessage) bool {
	if msg == nil {
		return false
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	s.controlQ = append(s.controlQ, msg)
	s.mu.Unlock()
	select {
	case s.ctrlWake <- struct{}{}:
	default:
	}
	return true
}

func (s *session) nextData() (*envelopepb.Envelope, bool) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, false
		}
		if len(s.dataQ) > 0 {
			env := s.dataQ[0]
			s.dataQ[0] = nil
			s.dataQ = s.dataQ[1:]
			s.mu.Unlock()
			return env, true
		}
		s.mu.Unlock()
		select {
		case <-s.dataWake:
		case <-s.ctx.Done():
			return nil, false
		}
	}
}

func (s *session) nextControl() (*envelopepb.ControlMessage, bool) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, false
		}
		if len(s.controlQ) > 0 {
			msg := s.controlQ[0]
			s.controlQ[0] = nil
			s.controlQ = s.controlQ[1:]
			s.mu.Unlock()
			return msg, true
		}
		s.mu.Unlock()
		select {
		case <-s.ctrlWake:
		case <-s.ctx.Done():
			return nil, false
		}
	}
}

func (s *session) close() {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.dataQ = nil
		s.controlQ = nil
		s.mu.Unlock()
		s.cancel()
		_ = s.conn.CloseWithError(0, "session closed")
		select {
		case s.dataWake <- struct{}{}:
		default:
		}
		select {
		case s.ctrlWake <- struct{}{}:
		default:
		}
	})
}

func (s *session) watch() {
	defer s.q.wg.Done()
	select {
	case <-s.conn.Context().Done():
	case <-s.ctx.Done():
	}
	s.close()

	s.q.mu.Lock()
	current := s.q.sessions[s.peer] == s
	if current {
		delete(s.q.sessions, s.peer)
	}
	s.q.mu.Unlock()
	if current && s.q.ctx.Err() == nil {
		if cb := s.q.callbacks(); cb.OnPeerDown != nil {
			cb.OnPeerDown(s.peer)
		}
	}
}

func (s *session) readLoop() {
	defer s.q.wg.Done()
	for {
		stream, err := s.conn.AcceptUniStream(s.ctx)
		if err != nil {
			return
		}
		s.q.wg.Add(1)
		go func() {
			defer s.q.wg.Done()
			s.readStream(stream)
		}()
	}
}

func (s *session) readStream(stream *quic.ReceiveStream) {
	var kind [1]byte
	if _, err := io.ReadFull(stream, kind[:]); err != nil {
		stream.CancelRead(1)
		return
	}
	switch kind[0] {
	case streamEnvelope:
		data, err := readFrame(stream)
		if err != nil {
			stream.CancelRead(1)
			return
		}
		env := new(envelopepb.Envelope)
		if err := proto.Unmarshal(data, env); err != nil {
			return
		}
		if cb := s.q.callbacks(); cb.OnEnvelope != nil {
			cb.OnEnvelope(s.peer, env)
		}
	case streamControl:
		for {
			data, err := readFrame(stream)
			if err != nil {
				return
			}
			msg := new(envelopepb.ControlMessage)
			if err := proto.Unmarshal(data, msg); err != nil {
				continue
			}
			if cb := s.q.callbacks(); cb.OnControl != nil {
				cb.OnControl(s.peer, msg)
			}
		}
	default:
		stream.CancelRead(1)
	}
}

func (s *session) dataWriter() {
	defer s.q.wg.Done()
	for {
		env, ok := s.nextData()
		if !ok {
			return
		}
		data, err := proto.Marshal(env)
		if err != nil {
			continue
		}
		stream, err := s.conn.OpenUniStreamSync(s.ctx)
		if err != nil {
			if s.ctx.Err() != nil {
				return
			}
			continue
		}
		if err := writeStreamFrame(stream, streamEnvelope, data); err != nil {
			stream.CancelWrite(1)
		}
		_ = stream.Close()
	}
}

func (s *session) controlWriter() {
	defer s.q.wg.Done()
	var stream *quic.SendStream
	for {
		msg, ok := s.nextControl()
		if !ok {
			return
		}
		data, err := proto.Marshal(msg)
		if err != nil {
			continue
		}
		for {
			if s.ctx.Err() != nil {
				return
			}
			if stream == nil {
				st, err := s.conn.OpenUniStreamSync(s.ctx)
				if err != nil {
					if !sleepCtx(s.ctx, 50*time.Millisecond) {
						return
					}
					continue
				}
				if err := writeAll(st, []byte{streamControl}); err != nil {
					st.CancelWrite(1)
					if !sleepCtx(s.ctx, 50*time.Millisecond) {
						return
					}
					continue
				}
				stream = st
			}
			if err := writeFrame(stream, data); err == nil {
				break
			}
			stream.CancelWrite(1)
			stream = nil
			if !sleepCtx(s.ctx, 50*time.Millisecond) {
				return
			}
		}
	}
}

func (s *session) heartbeatLoop() {
	defer s.q.wg.Done()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case now := <-ticker.C:
			s.enqueueControl(&envelopepb.ControlMessage{Kind: &envelopepb.ControlMessage_Heartbeat{
				Heartbeat: &envelopepb.Heartbeat{NodeId: s.q.nodeID, UnixNano: now.UnixNano()},
			}})
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func writeStreamFrame(w io.Writer, kind byte, data []byte) error {
	if err := writeAll(w, []byte{kind}); err != nil {
		return err
	}
	return writeFrame(w, data)
}

func writeFrame(w io.Writer, data []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(data)))
	if err := writeAll(w, hdr[:]); err != nil {
		return err
	}
	return writeAll(w, data)
}

func writeAll(w io.Writer, data []byte) error {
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

func readFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	data := make([]byte, n)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}
	return data, nil
}
