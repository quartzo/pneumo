package transport

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	envelopepb "pneumo/pkg/pb/envelope"
)

// canonicalAuthority normalizes a host:port identity (or a redis URL) to
// lower-case host plus explicit port.
func canonicalAuthority(raw string) (string, error) {
	hostport := raw
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil {
			return "", fmt.Errorf("redis identity: %w", err)
		}
		if u.Host == "" {
			return "", fmt.Errorf("redis identity: host is required")
		}
		hostport = u.Host
	}
	host, port, err := net.SplitHostPort(hostport)
	if err != nil {
		// Allow "host" without a port (defaults to 6379).
		host = hostport
		port = ""
	}
	host = strings.ToLower(strings.Trim(host, "[]"))
	if host == "" {
		return "", fmt.Errorf("redis identity: host is required")
	}
	if port == "" {
		port = "6379"
	}
	return net.JoinHostPort(host, port), nil
}

func authorityOfURL(rawURL string) (string, *url.URL, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", nil, fmt.Errorf("redis url: %w", err)
	}
	if u.Scheme != "redis" && u.Scheme != "rediss" {
		return "", nil, fmt.Errorf("redis url: unsupported scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return "", nil, fmt.Errorf("redis url: host is required")
	}
	authority, err := canonicalAuthority(u.Host)
	if err != nil {
		return "", nil, err
	}
	return authority, u, nil
}

// RedisIdentity derives the numeric realm ID from the canonical Redis URL
// authority (connection-level helper used for route hints).
func RedisIdentity(rawURL string) (realm uint64, authority string, err error) {
	authority, _, err = authorityOfURL(rawURL)
	if err != nil {
		return 0, "", err
	}
	realm, err = RedisRealmFromIdentity(authority)
	return realm, authority, err
}

// RedisRealmFromIdentity hashes a canonical advertised host:port identity.
func RedisRealmFromIdentity(identity string) (uint64, error) {
	authority, err := canonicalAuthority(identity)
	if err != nil {
		return 0, err
	}
	sum := sha256.Sum256([]byte(authority))
	realm := binary.BigEndian.Uint64(sum[:8])
	if realm == 0 {
		realm = 1
	}
	return realm, nil
}

// DefaultRedisIdentity returns the advertised identity implied by a Redis
// connection URL. For the conventional local endpoint
// (localhost/loopback:6379) it uses "<hostname>:6379" so independent machines
// do not all hash "localhost:6379" to the same realm.
func DefaultRedisIdentity(rawURL string) (string, error) {
	authority, _, err := authorityOfURL(rawURL)
	if err != nil {
		return "", err
	}
	host, port, err := net.SplitHostPort(authority)
	if err != nil {
		return "", err
	}
	ip := net.ParseIP(host)
	loopback := host == "localhost" || (ip != nil && ip.IsLoopback())
	if loopback && port == "6379" {
		hostname, err := os.Hostname()
		if err == nil && hostname != "" {
			return net.JoinHostPort(strings.ToLower(hostname), port), nil
		}
	}
	return authority, nil
}

func DefaultRedisRealm(rawURL string) (uint64, error) {
	identity, err := DefaultRedisIdentity(rawURL)
	if err != nil {
		return 0, err
	}
	return RedisRealmFromIdentity(identity)
}

// RandomNodeInstanceID generates the numeric identity of one runtime boot.
func RandomNodeInstanceID() uint64 {
	var b [8]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			panic(fmt.Sprintf("transport: crypto/rand failed: %v", err))
		}
		v := binary.BigEndian.Uint64(b[:])
		if v != 0 {
			return v
		}
	}
}

type RedisConfig struct {
	URL          string
	Identity     string // advertised canonical host:port; defaults from URL
	Realm        uint64
	NodeInstance uint64
	NodeAlias    string            // operator-facing alias in the realm's node directory
	Peers        map[string]string // node alias -> remote redis URL
	Seeds        []string          // realm discovery seed Redis URLs
	Logger       *slog.Logger
}

type remoteRoute struct {
	realm    uint64
	identity string
	url      string
	client   *redis.Client
}

type queuedEnvelope struct {
	realm uint64
	node  uint64
	env   *envelopepb.Envelope
}

// Redis is a Pub/Sub envelope transport with one channel per node and one
// unbounded outbound publish queue/writer per transport (node process).
// Local same-node delivery never calls this transport.
type Redis struct {
	cfg      RedisConfig
	client   *redis.Client
	pubsub   *redis.PubSub
	logger   *slog.Logger
	realm    uint64
	identity string
	alias    string

	peers   map[string]string
	routeMu sync.RWMutex
	routes  map[uint64]*remoteRoute

	ctx    context.Context
	cancel context.CancelFunc

	subMu      sync.Mutex
	subscribed map[uint64]struct{}

	outMu    sync.Mutex
	outQueue []queuedEnvelope
	outWake  chan struct{}
	closed   bool

	cbMu sync.RWMutex
	cb   Callbacks

	closeOnce sync.Once
	closeErr  error
}

func NewRedis(cfg RedisConfig) (*Redis, error) {
	if cfg.URL == "" {
		cfg.URL = DefaultRedisURL
	}
	if cfg.Identity == "" {
		identity, err := DefaultRedisIdentity(cfg.URL)
		if err != nil {
			return nil, err
		}
		cfg.Identity = identity
	}
	realm, err := RedisRealmFromIdentity(cfg.Identity)
	if err != nil {
		return nil, err
	}
	if cfg.Realm != 0 && cfg.Realm != realm {
		return nil, fmt.Errorf("transport: configured realm %d does not match identity realm %d", cfg.Realm, realm)
	}
	cfg.Realm = realm
	client, err := newRedisClient(cfg.URL)
	if err != nil {
		return nil, err
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	peers := make(map[string]string, len(cfg.Peers))
	for alias, url := range cfg.Peers {
		peers[alias] = url
	}
	t := &Redis{
		cfg:        cfg,
		client:     client,
		logger:     logger,
		realm:      realm,
		identity:   cfg.Identity,
		alias:      cfg.NodeAlias,
		peers:      peers,
		routes:     make(map[uint64]*remoteRoute),
		subscribed: make(map[uint64]struct{}),
		outWake:    make(chan struct{}, 1),
	}
	t.routes[realm] = &remoteRoute{realm: realm, identity: cfg.Identity, url: cfg.URL, client: client}
	for _, url := range peers {
		if _, err := t.internRouteURL(url); err != nil {
			_ = client.Close()
			return nil, err
		}
	}
	for _, url := range cfg.Seeds {
		if _, err := t.internRouteURL(url); err != nil {
			_ = client.Close()
			return nil, err
		}
	}
	return t, nil
}

func newRedisClient(rawURL string) (*redis.Client, error) {
	opts, err := redis.ParseURL(rawURL)
	if err != nil {
		return nil, fmt.Errorf("transport: parse redis url: %w", err)
	}
	return redis.NewClient(opts), nil
}

// internRouteURL interns url into the append-only realm route table. The
// advertised identity (not the connection scheme/credentials) determines the
// realm. A hash collision between different identities is rejected.
func (t *Redis) internRouteURL(rawURL string) (*remoteRoute, error) {
	identity, err := DefaultRedisIdentity(rawURL)
	if err != nil {
		return nil, err
	}
	realm, err := RedisRealmFromIdentity(identity)
	if err != nil {
		return nil, err
	}
	t.routeMu.Lock()
	defer t.routeMu.Unlock()
	if existing, ok := t.routes[realm]; ok {
		if existing.identity != identity {
			return nil, fmt.Errorf("transport: realm collision %d between %s and %s", realm, existing.identity, identity)
		}
		return existing, nil
	}
	client, err := newRedisClient(rawURL)
	if err != nil {
		return nil, err
	}
	route := &remoteRoute{realm: realm, identity: identity, url: rawURL, client: client}
	t.routes[realm] = route
	return route, nil
}

func (t *Redis) routeFor(realm uint64) (*remoteRoute, bool) {
	t.routeMu.RLock()
	r, ok := t.routes[realm]
	t.routeMu.RUnlock()
	return r, ok
}

// KnownRealms returns the realm IDs currently interned in the append-only
// route table (local realm included).
func (t *Redis) KnownRealms() []uint64 {
	t.routeMu.RLock()
	out := make([]uint64, 0, len(t.routes))
	for realm := range t.routes {
		out = append(out, realm)
	}
	t.routeMu.RUnlock()
	return out
}

func (t *Redis) Mode() string { return ModeRedis }

// InternRoute adds a remote realm Redis URL to the append-only route table.
func (t *Redis) InternRoute(rawURL string) error {
	_, err := t.internRouteURL(rawURL)
	return err
}

func (t *Redis) SetCallbacks(cb Callbacks) {
	t.cbMu.Lock()
	t.cb = cb
	t.cbMu.Unlock()
}

func (t *Redis) callbacks() Callbacks {
	t.cbMu.RLock()
	defer t.cbMu.RUnlock()
	return t.cb
}

func nodesKey(realm uint64) string {
	return fmt.Sprintf("pneumo:%016x:nodes", realm)
}

func nodeChannel(realm, node uint64) string {
	return fmt.Sprintf("pneumo:%016x:%016x", realm, node)
}

func parseNodeChannel(channel string) (uint64, bool) {
	idx := strings.LastIndexByte(channel, ':')
	if idx < 0 || idx+1 == len(channel) {
		return 0, false
	}
	node, err := strconv.ParseUint(channel[idx+1:], 16, 64)
	if err != nil {
		return 0, false
	}
	return node, true
}

func (t *Redis) Start(ctx context.Context) error {
	t.ctx, t.cancel = context.WithCancel(ctx)
	if err := t.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("transport: redis ping: %w", err)
	}
	if t.alias != "" && t.cfg.NodeInstance != 0 {
		if err := t.client.HSet(ctx, nodesKey(t.realm), t.alias, strconv.FormatUint(t.cfg.NodeInstance, 10)).Err(); err != nil {
			return fmt.Errorf("transport: register node alias: %w", err)
		}
	}
	t.pubsub = t.client.Subscribe(ctx)
	go t.receiveLoop()
	go t.publishLoop()
	return nil
}

func (t *Redis) receiveLoop() {
	ch := t.pubsub.Channel()
	for {
		select {
		case <-t.ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			node, ok := parseNodeChannel(msg.Channel)
			if !ok {
				continue
			}
			env := new(envelopepb.Envelope)
			if err := proto.Unmarshal([]byte(msg.Payload), env); err != nil {
				continue
			}
			if cb := t.callbacks(); cb.OnEnvelope != nil {
				cb.OnEnvelope(node, env)
			}
		}
	}
}

// SubscribeNode subscribes this transport to the single Redis channel of one
// node instance (0 selects the realm system namespace). Subscriptions are
// idempotent and never happen per actor mailbox.
func (t *Redis) SubscribeNode(node uint64) error {
	if t.pubsub == nil {
		return fmt.Errorf("transport: not started")
	}
	t.subMu.Lock()
	defer t.subMu.Unlock()
	if _, ok := t.subscribed[node]; ok {
		return nil
	}
	ctx, cancel := context.WithTimeout(t.ctx, 5*time.Second)
	defer cancel()
	if err := t.pubsub.Subscribe(ctx, nodeChannel(t.realm, node)); err != nil {
		return err
	}
	t.subscribed[node] = struct{}{}
	return nil
}

// Send enqueues env into the single unbounded outbound queue of this node
// process. The destination (realm, node) selects the Redis route/channel and
// is not stored in the envelope. It returns false when the transport is
// closed, the destination realm is unknown, or the envelope is invalid.
func (t *Redis) Send(realm, node uint64, env *envelopepb.Envelope) bool {
	if env == nil || env.GetActor() == 0 || realm == 0 {
		return false
	}
	if _, ok := t.routeFor(realm); !ok {
		return false // unknown realm route
	}
	t.outMu.Lock()
	if t.closed {
		t.outMu.Unlock()
		return false
	}
	t.outQueue = append(t.outQueue, queuedEnvelope{realm: realm, node: node, env: env})
	t.outMu.Unlock()
	select {
	case t.outWake <- struct{}{}:
	default:
	}
	return true
}

func (t *Redis) nextOutbound() (queuedEnvelope, bool) {
	for {
		t.outMu.Lock()
		if len(t.outQueue) > 0 {
			item := t.outQueue[0]
			t.outQueue[0] = queuedEnvelope{}
			t.outQueue = t.outQueue[1:]
			t.outMu.Unlock()
			return item, true
		}
		t.outMu.Unlock()
		select {
		case <-t.outWake:
		case <-t.ctx.Done():
			return queuedEnvelope{}, false
		}
	}
}

func (t *Redis) publishLoop() {
	for {
		item, ok := t.nextOutbound()
		if !ok {
			return
		}
		data, err := proto.Marshal(item.env)
		if err != nil {
			continue
		}
		route, ok := t.routeFor(item.realm)
		if !ok {
			continue
		}
		if err := route.client.Publish(t.ctx, nodeChannel(item.realm, item.node), data).Err(); err != nil {
			if t.ctx.Err() != nil {
				return
			}
			t.logger.Debug("redis publish failed", "realm", item.realm, "node", item.node, "err", err)
		}
	}
}

func (t *Redis) ResolveNode(ctx context.Context, alias string) (uint64, uint64, error) {
	// Local nodes first.
	if val, err := t.client.HGet(ctx, nodesKey(t.realm), alias).Result(); err == nil {
		id, err := strconv.ParseUint(val, 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("transport: invalid node instance for %q: %w", alias, err)
		}
		return t.realm, id, nil
	}
	// Configured remote peers: alias -> remote Redis URL.
	if rawURL, ok := t.peers[alias]; ok {
		route, err := t.internRouteURL(rawURL)
		if err != nil {
			return 0, 0, err
		}
		val, err := route.client.HGet(ctx, nodesKey(route.realm), alias).Result()
		if err != nil {
			return 0, 0, fmt.Errorf("transport: remote node alias %q: %w", alias, err)
		}
		id, err := strconv.ParseUint(val, 10, 64)
		if err != nil {
			return 0, 0, fmt.Errorf("transport: invalid node instance for %q: %w", alias, err)
		}
		return route.realm, id, nil
	}
	return 0, 0, fmt.Errorf("transport: node alias %q not found", alias)
}

// UnregisterNode removes alias from the realm node directory only when it
// still points to instance (the Tower uses this after a killed/crashed node).
func (t *Redis) UnregisterNode(ctx context.Context, alias string, instance uint64) error {
	if alias == "" || instance == 0 {
		return nil
	}
	val, err := t.client.HGet(ctx, nodesKey(t.realm), alias).Result()
	if err == redis.Nil {
		return nil
	}
	if err != nil {
		return err
	}
	if val != strconv.FormatUint(instance, 10) {
		return nil
	}
	return t.client.HDel(ctx, nodesKey(t.realm), alias).Err()
}

func (t *Redis) ListNodes(ctx context.Context) (map[string]uint64, error) {
	raw, err := t.client.HGetAll(ctx, nodesKey(t.realm)).Result()
	if err != nil {
		return nil, err
	}
	out := make(map[string]uint64, len(raw))
	for alias, val := range raw {
		if id, err := strconv.ParseUint(val, 10, 64); err == nil {
			out[alias] = id
		}
	}
	return out, nil
}

func (t *Redis) Close() error {
	t.closeOnce.Do(func() {
		if t.cancel != nil {
			if t.alias != "" && t.cfg.NodeInstance != 0 {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				val, err := t.client.HGet(ctx, nodesKey(t.realm), t.alias).Result()
				if err == nil && val == strconv.FormatUint(t.cfg.NodeInstance, 10) {
					_ = t.client.HDel(ctx, nodesKey(t.realm), t.alias).Err()
				}
				cancel()
			}
			t.cancel()
		}
		t.outMu.Lock()
		t.closed = true
		t.outQueue = nil
		t.outMu.Unlock()
		if t.pubsub != nil {
			_ = t.pubsub.Close()
		}
		t.closeErr = t.client.Close()
		t.routeMu.Lock()
		routes := make([]*remoteRoute, 0, len(t.routes))
		for realm, route := range t.routes {
			if realm != t.realm {
				routes = append(routes, route)
			}
		}
		t.routeMu.Unlock()
		for _, route := range routes {
			_ = route.client.Close()
		}
	})
	return t.closeErr
}
