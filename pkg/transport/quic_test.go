package transport

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	envelopepb "pneumo/pkg/pb/envelope"
)

func reserveUDPAddr(t *testing.T) string {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve udp port: %v", err)
	}
	addr := pc.LocalAddr().String()
	_ = pc.Close()
	return addr
}

func waitChan[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		var zero T
		t.Fatalf("timed out waiting for %s", what)
		return zero
	}
}

func TestQUICDeliversEnvelopesAndControlBetweenNodes(t *testing.T) {
	addrA := reserveUDPAddr(t)
	addrB := reserveUDPAddr(t)

	a, err := NewQUIC(QUICConfig{
		NodeID:     "node-a",
		ListenAddr: addrA,
		Peers:      map[string]string{"node-b": addrB},
	})
	if err != nil {
		t.Fatalf("NewQUIC a: %v", err)
	}
	b, err := NewQUIC(QUICConfig{
		NodeID:     "node-b",
		ListenAddr: addrB,
		Peers:      map[string]string{"node-a": addrA},
	})
	if err != nil {
		t.Fatalf("NewQUIC b: %v", err)
	}

	peerUpA := make(chan string, 8)
	peerUpB := make(chan string, 8)
	envAtB := make(chan *envelopepb.Envelope, 8)
	ctrlAtA := make(chan *envelopepb.ControlMessage, 8)
	b.SetCallbacks(Callbacks{
		OnPeerUp:   func(p string) { peerUpB <- p },
		OnEnvelope: func(_ string, env *envelopepb.Envelope) { envAtB <- env },
	})
	a.SetCallbacks(Callbacks{
		OnPeerUp:  func(p string) { peerUpA <- p },
		OnControl: func(_ string, msg *envelopepb.ControlMessage) { ctrlAtA <- msg },
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := a.Start(ctx); err != nil {
		t.Fatalf("Start a: %v", err)
	}
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start b: %v", err)
	}
	defer a.Close()
	defer b.Close()

	waitChan(t, "peer-up a", peerUpA)
	waitChan(t, "peer-up b", peerUpB)

	want := &envelopepb.Envelope{
		TargetActorId:  42,
		TargetEpoch:    99,
		SenderActorId:  7,
		MsgType:        "pneumo.pipeline.v1.TaskEvent",
		Payload:        []byte{1, 2, 3},
		CorrelationId:  "corr",
		ReplyToActorId: 0,
		TraceId:        []byte{4, 5},
	}
	if !a.Send("node-b", want) {
		t.Fatal("Send returned false with an active session")
	}
	got := waitChan(t, "envelope at b", envAtB)
	if !proto.Equal(got, want) {
		t.Fatalf("envelope mismatch:\n got %v\nwant %v", got, want)
	}

	// The dedicated control stream is persistent and carries multiple frames.
	for i := 0; i < 2; i++ {
		reg := &envelopepb.ControlMessage{Kind: &envelopepb.ControlMessage_ActorRegister{
			ActorRegister: &envelopepb.ActorRegister{
				ActorId: uint64(100 + i), ActorType: "worker", NodeId: "node-b", Epoch: 9, State: "running", Name: "worker-0",
			},
		}}
		if !b.SendControl("node-a", reg) {
			t.Fatalf("SendControl %d returned false", i)
		}
		gotCtrl := waitChan(t, "control at a", ctrlAtA)
		if gotCtrl.GetActorRegister().GetActorId() != uint64(100+i) || gotCtrl.GetActorRegister().GetEpoch() != 9 {
			t.Fatalf("control %d = %+v", i, gotCtrl.GetActorRegister())
		}
	}
}

func TestQUICSendWithoutSessionIsLostWithoutBlocking(t *testing.T) {
	q, err := NewQUIC(QUICConfig{
		NodeID:     "solo",
		ListenAddr: reserveUDPAddr(t),
		Peers:      map[string]string{"missing": "127.0.0.1:1"},
	})
	if err != nil {
		t.Fatalf("NewQUIC: %v", err)
	}
	if q.Send("missing", &envelopepb.Envelope{TargetActorId: 1}) {
		t.Fatal("Send returned true without a session")
	}
	if q.SendControl("missing", &envelopepb.ControlMessage{}) {
		t.Fatal("SendControl returned true without a session")
	}
}
