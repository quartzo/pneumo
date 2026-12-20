package tower

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	nodecontrolpb "pneumo/pkg/pb/nodecontrol"
	"pneumo/pkg/transport"
)

func TestTowerDaemonAuthorizesAdHocNodeLaunch(t *testing.T) {
	mr := miniredis.RunT(t)
	redisURL := "redis://" + mr.Addr()
	identity, err := transport.DefaultRedisIdentity(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	host := &HostConfig{RedisURL: redisURL, RedisIdentity: identity}
	daemon, err := NewDaemon(host, map[string]actor.Factory{}, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- daemon.Run(ctx) }()
	select {
	case <-daemon.Ready():
	case <-time.After(3 * time.Second):
		t.Fatal("daemon did not become ready")
	}

	nodeTOML := fmt.Sprintf(`node_id = "n1"
redis_url = %q
metrics_addr = "127.0.0.1:0"
boot_timeout = "5s"
`, redisURL)

	callCtx, callCancel := context.WithTimeout(context.Background(), 8*time.Second)
	resp, err := StartNodeAdHoc(callCtx, &Config{RedisURL: redisURL, RedisIdentity: identity}, nodeTOML)
	callCancel()
	if err != nil {
		t.Fatalf("StartNodeAdHoc: %v", err)
	}
	if !resp.GetOk() || resp.GetNodeId() != "n1" || resp.GetNodeInstance() == 0 {
		t.Fatalf("start response = %+v", resp)
	}
	instance := resp.GetNodeInstance()

	nodes, err := ListNodes(context.Background(), redisURL)
	if err != nil || nodes["n1"] != instance {
		t.Fatalf("node directory = %v, %v; want n1=%d", nodes, err, instance)
	}
	tree, err := GetTree(context.Background(), redisURL, "n1")
	if err != nil || tree.GetNodeId() != "n1" {
		t.Fatalf("GetTree = %v, %v", tree, err)
	}

	// A node cannot be launched twice under the same alias.
	dupCtx, dupCancel := context.WithTimeout(context.Background(), 5*time.Second)
	dup, err := StartNodeAdHoc(dupCtx, &Config{RedisURL: redisURL, RedisIdentity: identity}, nodeTOML)
	dupCancel()
	if err != nil {
		t.Fatalf("duplicate StartNodeAdHoc transport error: %v", err)
	}
	if dup.GetOk() {
		t.Fatal("duplicate node launch was accepted")
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	stopped, err := StopNodeAdHoc(stopCtx, redisURL, identity, "n1")
	stopCancel()
	if err != nil || !stopped.GetOk() {
		t.Fatalf("StopNodeAdHoc = %v, %v", stopped, err)
	}
	nodes, err = ListNodes(context.Background(), redisURL)
	if err != nil || nodes["n1"] != 0 {
		t.Fatalf("node n1 still registered after stop: %v, %v", nodes, err)
	}
	stopCtx, stopCancel = context.WithTimeout(context.Background(), 5*time.Second)
	again, err := StopNodeAdHoc(stopCtx, redisURL, identity, "n1")
	stopCancel()
	if err != nil || again.GetOk() {
		t.Fatalf("second stop = %v, %v; want ok=false", again, err)
	}

	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("daemon Run: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("daemon did not stop")
	}
}

func startDaemonForTest(t *testing.T, host *HostConfig) (func(), <-chan error) {
	t.Helper()
	daemon, err := NewDaemon(host, map[string]actor.Factory{}, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- daemon.Run(ctx) }()
	select {
	case <-daemon.Ready():
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("daemon did not become ready")
	}
	stop := func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("daemon Run: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("daemon did not stop")
		}
	}
	return stop, done
}

func controllerStatus(t *testing.T, redisURL, identity, alias string) *nodecontrolpb.NodeStatus {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := ListControllerNodes(ctx, redisURL, identity)
	if err != nil {
		t.Fatalf("ListControllerNodes: %v", err)
	}
	for _, node := range resp.GetNodes() {
		if node.GetNodeId() == alias {
			return node
		}
	}
	return nil
}

func TestTowerDaemonPersistentEnableDisablePolicy(t *testing.T) {
	mr := miniredis.RunT(t)
	redisURL := "redis://" + mr.Addr()
	hostPath := filepath.Join(t.TempDir(), "tower.toml")
	if err := os.WriteFile(hostPath, []byte(fmt.Sprintf("redis_url = %q\n", redisURL)), 0o600); err != nil {
		t.Fatal(err)
	}
	host, err := LoadHostConfig(hostPath)
	if err != nil {
		t.Fatal(err)
	}
	identity := host.RedisIdentity
	nodeTOML := fmt.Sprintf(`node_id = "n1"
redis_url = %q
metrics_addr = "127.0.0.1:0"
boot_timeout = "5s"
`, redisURL)

	stop, _ := startDaemonForTest(t, host)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNode(ctx, redisURL, identity, "", nodeTOML, true)
	cancel()
	if err != nil || !enabled.GetOk() || !enabled.GetEnabled() || enabled.GetNodeId() != "n1" {
		t.Fatalf("EnableNode = %v, %v", enabled, err)
	}
	status := controllerStatus(t, redisURL, identity, "n1")
	if status == nil || !status.GetRunning() || !status.GetAutoStart() || status.GetNodeInstance() == 0 {
		t.Fatalf("status after enable = %v", status)
	}
	instance := status.GetNodeInstance()

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	stopped, err := StopNodeAdHoc(stopCtx, redisURL, identity, "n1")
	stopCancel()
	if err != nil || !stopped.GetOk() {
		t.Fatalf("stop = %v, %v", stopped, err)
	}
	status = controllerStatus(t, redisURL, identity, "n1")
	if status == nil || status.GetRunning() || !status.GetAutoStart() || status.GetNodeInstance() != 0 {
		t.Fatalf("status after stop = %v", status)
	}

	// Restarting the Tower re-applies the persisted auto-start policy.
	stop()
	stop, _ = startDaemonForTest(t, host)
	status = controllerStatus(t, redisURL, identity, "n1")
	if status == nil || !status.GetRunning() || !status.GetAutoStart() || status.GetNodeInstance() == 0 {
		t.Fatalf("status after daemon restart = %v", status)
	}
	if status.GetNodeInstance() == instance {
		t.Fatalf("restart reused node_instance %d", instance)
	}

	// Disable with stop_now persists the disabled state.
	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	disabled, err := DisableNode(ctx, redisURL, identity, "n1", true)
	cancel()
	if err != nil || !disabled.GetOk() || disabled.GetEnabled() {
		t.Fatalf("DisableNode = %v, %v", disabled, err)
	}
	status = controllerStatus(t, redisURL, identity, "n1")
	if status == nil || status.GetRunning() || status.GetAutoStart() {
		t.Fatalf("status after disable = %v", status)
	}

	// Enabling an already stored node does not need its config again.
	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	reenabled, err := EnableNode(ctx, redisURL, identity, "n1", "", false)
	cancel()
	if err != nil || !reenabled.GetOk() || !reenabled.GetEnabled() {
		t.Fatalf("EnableNode stored = %v, %v", reenabled, err)
	}
	status = controllerStatus(t, redisURL, identity, "n1")
	if status == nil || status.GetRunning() || !status.GetAutoStart() {
		t.Fatalf("status after re-enable = %v", status)
	}

	// Disable again and verify the disabled policy survives a full restart.
	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	disabled, err = DisableNode(ctx, redisURL, identity, "n1", true)
	cancel()
	if err != nil || !disabled.GetOk() {
		t.Fatalf("second DisableNode = %v, %v", disabled, err)
	}
	stop()
	stop, _ = startDaemonForTest(t, host)
	status = controllerStatus(t, redisURL, identity, "n1")
	if status == nil || status.GetRunning() || status.GetAutoStart() {
		t.Fatalf("status after disabled restart = %v", status)
	}
	stop()
}

func TestActorCanManageNodesThroughTowerController(t *testing.T) {
	mr := miniredis.RunT(t)
	redisURL := "redis://" + mr.Addr()
	identity, err := transport.DefaultRedisIdentity(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	host := &HostConfig{RedisURL: redisURL, RedisIdentity: identity}
	stopDaemon, _ := startDaemonForTest(t, host)
	defer stopDaemon()

	realm, err := transport.RedisRealmFromIdentity(identity)
	if err != nil {
		t.Fatal(err)
	}
	appInstance := transport.RandomNodeInstanceID()
	appTr, err := transport.NewRedis(transport.RedisConfig{
		URL: redisURL, Identity: identity, Realm: realm,
		NodeInstance: appInstance, NodeAlias: "manager-node",
	})
	if err != nil {
		t.Fatal(err)
	}
	trCtx, trCancel := context.WithCancel(context.Background())
	if err := appTr.Start(trCtx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = appTr.Close()
		trCancel()
	}()
	appRt := actor.NewRuntime(realm, appInstance, "manager-node", appTr, actor.NoopMetrics{})

	mgmtID := appRt.NextActorID()
	mb := appRt.NewMailbox("manager", appRt.Epoch())
	appRt.RegisterLocal(mgmtID, "", "manager", mb, actor.StateStarting)
	appRt.SetLocalState(mgmtID, actor.StateRunning)
	loopCtx, loopCancel := context.WithCancel(context.Background())
	loop := &actor.Loop{
		ActorID: mgmtID, ActorType: "manager", NodeID: "manager-node",
		Mailbox: mb, Metrics: actor.NoopMetrics{}, Reply: appRt.SendReply,
		Handler: actor.HandlerFunc(func(ctx context.Context, msg *actor.Message) (proto.Message, error) {
			req, ok := msg.Payload.(proto.Message)
			if !ok {
				return nil, nil
			}
			return AskController(ctx, appRt, req)
		}),
	}
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		_ = loop.Run(loopCtx)
	}()
	cleanupLoop := func() {
		loopCancel()
		mb.Close()
		<-loopDone
	}
	defer cleanupLoop()

	mgmtTarget := appRt.Target(appRt.LocalRef(mgmtID))
	nodeTOML := fmt.Sprintf(`node_id = "managed-by-actor"
redis_url = %q
metrics_addr = "127.0.0.1:0"
boot_timeout = "5s"
`, redisURL)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	msg, err := actor.Ask(ctx, mgmtTarget, &nodecontrolpb.EnableNodeRequest{ConfigToml: nodeTOML, StartNow: true})
	cancel()
	if err != nil {
		t.Fatalf("actor Ask enable: %v", err)
	}
	enabled, ok := msg.(*nodecontrolpb.PolicyResponse)
	if !ok || !enabled.GetOk() || !enabled.GetEnabled() {
		t.Fatalf("actor enable response = %v", msg)
	}
	status := controllerStatus(t, redisURL, identity, "managed-by-actor")
	if status == nil || !status.GetRunning() || !status.GetAutoStart() {
		t.Fatalf("status after actor enable = %v", status)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	msg, err = actor.Ask(ctx, mgmtTarget, &nodecontrolpb.ListNodeStatusesRequest{})
	cancel()
	if err != nil {
		t.Fatalf("actor Ask status: %v", err)
	}
	list, ok := msg.(*nodecontrolpb.ListNodeStatusesResponse)
	if !ok || len(list.GetNodes()) != 1 || !list.GetNodes()[0].GetRunning() {
		t.Fatalf("actor status response = %v", msg)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	msg, err = actor.Ask(ctx, mgmtTarget, &nodecontrolpb.DisableNodeRequest{NodeId: "managed-by-actor", StopNow: true})
	cancel()
	if err != nil {
		t.Fatalf("actor Ask disable: %v", err)
	}
	disabled, ok := msg.(*nodecontrolpb.PolicyResponse)
	if !ok || !disabled.GetOk() || disabled.GetEnabled() {
		t.Fatalf("actor disable response = %v", msg)
	}
	status = controllerStatus(t, redisURL, identity, "managed-by-actor")
	if status == nil || status.GetRunning() || status.GetAutoStart() {
		t.Fatalf("status after actor disable = %v", status)
	}
}
