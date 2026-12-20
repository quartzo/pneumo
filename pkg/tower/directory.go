package tower

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	directorypb "pneumo/pkg/pb/directory"
	"pneumo/pkg/transport"
)

// directoryActor is the realm's discovery service, hosted at the reserved
// system mailbox (realm, 0, SystemDirectoryActorID) and registered locally as
// "__directory". It gossips the complete append-only realm directory to every
// peer it knows. There is no per-entry delta and no consensus.

type directoryTickMsg struct{}
type directoryStartMsg struct{}

type directoryPeer struct {
	info      *directorypb.RealmInfo
	firstSeen time.Time
	lastHeard time.Time
	lastSent  time.Time
	dormant   bool
}

type directoryActor struct {
	rt     *actor.Runtime
	self   *directorypb.RealmInfo
	selfID actor.ActorRef
	log    *slog.Logger

	mailbox   *actor.Mailbox
	cancel    context.CancelFunc
	loopDone  chan struct{}
	closeOnce sync.Once
	tickStop  chan struct{}

	// Owned by the directory actor loop.
	peers map[uint64]*directoryPeer
}

func newDirectoryActor(rt *actor.Runtime, cfg *Config, log *slog.Logger) *directoryActor {
	d := &directoryActor{
		rt:       rt,
		self:     &directorypb.RealmInfo{Realm: rt.Realm(), RedisUrl: "redis://" + cfg.RedisIdentity},
		selfID:   rt.SystemRef(actor.SystemDirectoryActorID),
		log:      log,
		mailbox:  rt.NewMailbox("directory", rt.Epoch()),
		loopDone: make(chan struct{}),
		tickStop: make(chan struct{}),
		peers:    make(map[uint64]*directoryPeer),
	}
	now := time.Now()
	d.peers[d.self.GetRealm()] = &directoryPeer{info: &directorypb.RealmInfo{Realm: d.self.GetRealm(), RedisUrl: d.self.GetRedisUrl()}, firstSeen: now, lastHeard: now}
	for _, seedURL := range cfg.DiscoverySeeds {
		realm, err := transport.DefaultRedisRealm(seedURL)
		if err != nil || realm == d.self.GetRealm() {
			continue
		}
		_ = rt.InternRoute(seedURL)
		d.peers[realm] = &directoryPeer{
			info:      &directorypb.RealmInfo{Realm: realm, RedisUrl: seedURL},
			firstSeen: now,
		}
	}
	rt.RegisterSystemLocal(actor.SystemDirectoryActorID, "__directory", "directory", d.mailbox)
	ctx, cancel := context.WithCancel(context.Background())
	d.cancel = cancel
	loop := &actor.Loop{
		ActorID:   actor.SystemDirectoryActorID,
		ActorType: "directory",
		NodeID:    rt.NodeID(),
		Mailbox:   d.mailbox,
		Handler:   actor.HandlerFunc(d.handle),
		Metrics:   actor.NoopMetrics{},
	}
	go func() {
		defer close(d.loopDone)
		_ = loop.Run(ctx)
	}()
	go d.ticker()
	d.post(&directoryStartMsg{})
	return d
}

func (d *directoryActor) post(payload any) {
	d.mailbox.Deliver(&actor.Message{Target: d.selfID, Type: "directory.internal", Payload: payload})
}

func (d *directoryActor) ticker() {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-d.tickStop:
			return
		case <-t.C:
			d.post(&directoryTickMsg{})
		}
	}
}

func (d *directoryActor) close() {
	d.closeOnce.Do(func() {
		close(d.tickStop)
		d.cancel()
		d.mailbox.Close()
		<-d.loopDone
		d.rt.RemoveSystemLocal(actor.SystemDirectoryActorID)
	})
}

func (d *directoryActor) handle(_ context.Context, msg *actor.Message) (proto.Message, error) {
	switch payload := msg.Payload.(type) {
	case *directoryStartMsg:
		d.syncAll(time.Now(), true)
	case *directoryTickMsg:
		d.syncAll(time.Now(), false)
	case *directorypb.DirectoryState:
		d.merge(payload, msg.Sender, time.Now())
	}
	return nil, nil
}

func (d *directoryActor) merge(state *directorypb.DirectoryState, sender actor.ActorRef, now time.Time) {
	if sender.Realm != 0 {
		if peer, ok := d.peers[sender.Realm]; ok && sender.Realm != d.self.GetRealm() {
			peer.lastHeard = now
			peer.dormant = false
		}
	}
	added := false
	for _, entry := range state.GetEntries() {
		if entry == nil || entry.GetRealm() == 0 || entry.GetRedisUrl() == "" {
			continue
		}
		actual, err := transport.DefaultRedisRealm(entry.GetRedisUrl())
		if err != nil || actual != entry.GetRealm() {
			continue // self-verifying record failed
		}
		if _, known := d.peers[actual]; known {
			continue
		}
		if err := d.rt.InternRoute(entry.GetRedisUrl()); err != nil {
			d.log.Warn("directory route rejected", "realm", entry.GetRealm(), "err", err)
			continue
		}
		d.peers[actual] = &directoryPeer{
			info:      &directorypb.RealmInfo{Realm: actual, RedisUrl: entry.GetRedisUrl()},
			firstSeen: now,
		}
		added = true
	}
	if added {
		d.syncAll(now, true)
	}
}

func (d *directoryActor) syncAll(now time.Time, force bool) {
	entries := make([]*directorypb.RealmInfo, 0, len(d.peers))
	for _, peer := range d.peers {
		entries = append(entries, &directorypb.RealmInfo{Realm: peer.info.GetRealm(), RedisUrl: peer.info.GetRedisUrl()})
	}
	state := &directorypb.DirectoryState{Entries: entries}
	for realm, peer := range d.peers {
		if realm == d.self.GetRealm() || peer.dormant {
			continue
		}
		last := peer.lastHeard
		if last.IsZero() {
			last = peer.firstSeen
		}
		// Give up routine attempts after 7 days without any sign of life. The
		// identity mapping is never removed; an incoming directory message
		// revives the peer.
		if now.Sub(last) > 7*24*time.Hour {
			peer.dormant = true
			continue
		}
		if !force {
			if peer.lastHeard.IsZero() {
				if !peer.lastSent.IsZero() && now.Sub(peer.lastSent) < time.Second {
					continue
				}
			} else if !peer.lastSent.IsZero() && now.Sub(peer.lastSent) < 24*time.Hour {
				continue
			}
		}
		peer.lastSent = now
		actor.TellAs(d.selfID, d.rt.Target(actor.SystemDirectoryRef(realm)), state)
	}
}
