package tower

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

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
	daemon, err := NewDaemon(host, quietLogger())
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

	nodeTOML := nodeProcessPrefix(redisURL, "n1", "", nil)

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
	daemon, err := NewDaemon(host, quietLogger())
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

func nodeProcessPrefix(redisURL, alias, workDir string, env map[string]string) string {
	merged := make(map[string]string, len(env)+1)
	for k, v := range env {
		merged[k] = v
	}
	merged["GO_WANT_NODE_HELPER"] = "1"
	var b strings.Builder
	fmt.Fprintf(&b, "node_id = %q\nexecutable = %q\nargs = [\"-test.run=TestNodeHelperProcess\"]\n", alias, os.Args[0])
	fmt.Fprintf(&b, "redis_url = %q\nmetrics_addr = \"127.0.0.1:0\"\ndrain_timeout = \"2s\"\nboot_timeout = \"5s\"\n", redisURL)
	if workDir != "" {
		fmt.Fprintf(&b, "work_dir = %q\n", workDir)
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b.WriteString("\n[env]\n")
	for _, k := range keys {
		fmt.Fprintf(&b, "%s = %q\n", k, merged[k])
	}
	return b.String()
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
	nodeTOML := nodeProcessPrefix(redisURL, "n1", "", nil)

	stop, _ := startDaemonForTest(t, host)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNodePolicy(ctx, redisURL, identity, "", nodeTOML, NodePolicy{
		Restart:     nodeRestartAlways,
		MaxRestarts: 3,
		Window:      90 * time.Second,
		Backoff:     2 * time.Second,
		MaxBackoff:  10 * time.Second,
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() || !enabled.GetEnabled() || enabled.GetNodeId() != "n1" {
		t.Fatalf("EnableNode = %v, %v", enabled, err)
	}
	status := controllerStatus(t, redisURL, identity, "n1")
	if status == nil || !status.GetRunning() || !status.GetAutoStart() || status.GetNodeInstance() == 0 {
		t.Fatalf("status after enable = %v", status)
	}
	if status.GetRestart() != nodeRestartAlways || status.GetMaxRestarts() != 3 || status.GetState() != nodeStateRunning {
		t.Fatalf("status policy fields after enable = %v", status)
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
	if status.GetRestart() != nodeRestartAlways || status.GetMaxRestarts() != 3 {
		t.Fatalf("restart policy not persisted across daemon restart: %v", status)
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

	nodeTOML := nodeProcessPrefix(redisURL, "managed-by-actor", "", nil)
	replyID := appRt.NextActorID()
	replyMB := appRt.NewMailbox("reply", appRt.Epoch())
	replyCh := make(chan actor.Message, 4)
	setupActor := func(id actor.ActorID, typ string, mb *actor.Mailbox, handler actor.HandlerFunc) func() {
		appRt.RegisterLocal(id, "", typ, mb, actor.StateStarting)
		appRt.SetLocalState(id, actor.StateRunning)
		ctx, cancel := context.WithCancel(context.Background())
		loop := &actor.Loop{ActorID: id, ActorType: typ, NodeID: "manager-node", Mailbox: mb, Metrics: actor.NoopMetrics{}, Handler: handler}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = loop.Run(ctx)
		}()
		return func() {
			cancel()
			mb.Close()
			<-done
		}
	}
	cleanupReply := setupActor(replyID, "reply", replyMB, actor.HandlerFunc(func(_ context.Context, msg *actor.Message) error {
		replyCh <- *msg
		return nil
	}))
	defer cleanupReply()

	mgmtID := appRt.NextActorID()
	mgmtMB := appRt.NewMailbox("manager", appRt.Epoch())
	cleanupMgmt := setupActor(mgmtID, "manager", mgmtMB, actor.HandlerFunc(func(_ context.Context, msg *actor.Message) error {
		cmd, ok := msg.Payload.(*wrapperspb.StringValue)
		if !ok {
			return nil
		}
		replyTo := &nodecontrolpb.ReplyTarget{Realm: realm, Node: appInstance, Actor: uint64(replyID)}
		controller := appRt.Target(actor.SystemControllerRef(realm))
		switch cmd.GetValue() {
		case "enable":
			actor.Tell(controller, &nodecontrolpb.EnableNodeRequest{
				ConfigToml: nodeTOML, StartNow: true, ReplyTo: replyTo,
			})
		case "status":
			actor.Tell(controller, &nodecontrolpb.ListNodeStatusesRequest{ReplyTo: replyTo})
		case "disable":
			actor.Tell(controller, &nodecontrolpb.DisableNodeRequest{
				NodeId: "managed-by-actor", StopNow: true, ReplyTo: replyTo,
			})
		}
		return nil
	}))
	defer cleanupMgmt()

	mgmtTarget := appRt.Target(appRt.LocalRef(mgmtID))
	ask := func(cmd string) proto.Message {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		actor.Tell(mgmtTarget, wrapperspb.String(cmd))
		select {
		case msg := <-replyCh:
			return msg.Payload.(proto.Message)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s reply", cmd)
			return nil
		}
	}

	msg := ask("enable")
	enabled, ok := msg.(*nodecontrolpb.PolicyResponse)
	if !ok || !enabled.GetOk() || !enabled.GetEnabled() {
		t.Fatalf("actor enable response = %v", msg)
	}
	status := controllerStatus(t, redisURL, identity, "managed-by-actor")
	if status == nil || !status.GetRunning() || !status.GetAutoStart() {
		t.Fatalf("status after actor enable = %v", status)
	}

	msg = ask("status")
	list, ok := msg.(*nodecontrolpb.ListNodeStatusesResponse)
	if !ok || len(list.GetNodes()) != 1 || !list.GetNodes()[0].GetRunning() {
		t.Fatalf("actor status response = %v", msg)
	}

	msg = ask("disable")
	disabled, ok := msg.(*nodecontrolpb.PolicyResponse)
	if !ok || !disabled.GetOk() || disabled.GetEnabled() {
		t.Fatalf("actor disable response = %v", msg)
	}
	status = controllerStatus(t, redisURL, identity, "managed-by-actor")
	if status == nil || status.GetRunning() || status.GetAutoStart() {
		t.Fatalf("status after actor disable = %v", status)
	}
}

func TestNodeBackoffDelayExponentialAndCap(t *testing.T) {
	base, max := time.Second, 5*time.Second
	cases := []struct {
		failures int
		want     time.Duration
	}{
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{4, 5 * time.Second},
		{10, 5 * time.Second},
	}
	for _, tc := range cases {
		if got := nodeBackoffDelay(base, max, tc.failures); got != tc.want {
			t.Fatalf("nodeBackoffDelay(%d) = %s, want %s", tc.failures, got, tc.want)
		}
	}
}

func crasherNodeTOML(redisURL, alias string) string {
	return nodeProcessPrefix(redisURL, alias, "", nil) + `
[[supervisor]]
id = "root"
strategy = "one_for_one"
max_restarts = 0
window = "30s"

[[actor]]
id = "crasher"
type = "crasher"
supervisor = "root"
`
}

func newClientRuntime(t *testing.T, redisURL, identity string) *actor.Runtime {
	t.Helper()
	realm, err := transport.RedisRealmFromIdentity(identity)
	if err != nil {
		t.Fatal(err)
	}
	instance := transport.RandomNodeInstanceID()
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL: redisURL, Identity: identity, Realm: realm,
		NodeInstance: instance, NodeAlias: "test-client",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := tr.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = tr.Close()
		cancel()
	})
	return actor.NewRuntime(realm, instance, "test-client", tr, actor.NoopMetrics{})
}

func triggerNodeCrash(t *testing.T, rt *actor.Runtime, nodeAlias, actorName string) {
	t.Helper()
	var target actor.Target
	deadline := time.Now().Add(2 * time.Second)
	for target == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		tg, ok := actor.ResolveTarget(ctx, rt.RemoteNameTarget(nodeAlias, actorName))
		cancel()
		if ok {
			target = tg
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("could not resolve %s/%s", nodeAlias, actorName)
		}
		time.Sleep(5 * time.Millisecond)
	}
	actor.Tell(target, &nodecontrolpb.ListNodeStatusesRequest{})
}

func startCrasherDaemon(t *testing.T) (redisURL, identity string, stop func()) {
	t.Helper()
	mr := miniredis.RunT(t)
	redisURL = "redis://" + mr.Addr()
	var err error
	identity, err = transport.DefaultRedisIdentity(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	host := &HostConfig{RedisURL: redisURL, RedisIdentity: identity}
	daemon, err := NewDaemon(host, quietLogger())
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
	stop = func() {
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
	return redisURL, identity, stop
}

func TestNodeRestartBackoffAndCrashLoop(t *testing.T) {
	redisURL, identity, stopDaemon := startCrasherDaemon(t)
	defer stopDaemon()
	client := newClientRuntime(t, redisURL, identity)
	nodeTOML := crasherNodeTOML(redisURL, "crashy")

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNodePolicy(ctx, redisURL, identity, "", nodeTOML, NodePolicy{
		Restart:     nodeRestartOnFailure,
		MaxRestarts: 2,
		Window:      5 * time.Second,
		Backoff:     150 * time.Millisecond,
		MaxBackoff:  400 * time.Millisecond,
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() || !enabled.GetEnabled() {
		t.Fatalf("EnableNodePolicy = %v, %v", enabled, err)
	}

	status := controllerStatus(t, redisURL, identity, "crashy")
	if status == nil || !status.GetRunning() || status.GetState() != nodeStateRunning {
		t.Fatalf("initial status = %v", status)
	}
	first := status.GetNodeInstance()
	if status.GetRestart() != nodeRestartOnFailure || status.GetMaxRestarts() != 2 {
		t.Fatalf("status policy fields = %v", status)
	}

	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "first node failure in backoff", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetState() == nodeStateBackoff && s.GetConsecutiveFailures() == 1 && !s.GetRunning()
	})
	waitFor(t, "first automatic restart", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning() && s.GetNodeInstance() != first && s.GetRestarts() == 1
	})

	second := controllerStatus(t, redisURL, identity, "crashy").GetNodeInstance()
	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "second node failure in backoff", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetState() == nodeStateBackoff && s.GetConsecutiveFailures() == 2 && !s.GetRunning()
	})
	waitFor(t, "second automatic restart", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning() && s.GetNodeInstance() != second && s.GetRestarts() == 2
	})

	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "crash loop", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetState() == nodeStateCrashLoop && s.GetConsecutiveFailures() == 3 && !s.GetRunning()
	})
	time.Sleep(300 * time.Millisecond)
	status = controllerStatus(t, redisURL, identity, "crashy")
	if status == nil || status.GetRunning() || status.GetState() != nodeStateCrashLoop || status.GetNextRestartInMs() != 0 {
		t.Fatalf("crash_loop status changed = %v", status)
	}
	nodes, err := ListNodes(context.Background(), redisURL)
	if err != nil || nodes["crashy"] != 0 {
		t.Fatalf("crashed node alias still in Redis directory: %v, %v", nodes, err)
	}

	// Manual start resets the consecutive failure counter and leaves crash_loop.
	startCtx, startCancel := context.WithTimeout(context.Background(), 8*time.Second)
	started, err := StartNode(startCtx, redisURL, identity, "crashy")
	startCancel()
	if err != nil || !started.GetOk() {
		t.Fatalf("StartNode after crash_loop = %v, %v", started, err)
	}
	status = controllerStatus(t, redisURL, identity, "crashy")
	if status == nil || !status.GetRunning() || status.GetState() != nodeStateRunning || status.GetConsecutiveFailures() != 0 {
		t.Fatalf("status after manual start = %v", status)
	}
}

func TestNodeRestartStabilityWindowResetsFailures(t *testing.T) {
	redisURL, identity, stopDaemon := startCrasherDaemon(t)
	defer stopDaemon()
	client := newClientRuntime(t, redisURL, identity)
	nodeTOML := crasherNodeTOML(redisURL, "crashy")

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNodePolicy(ctx, redisURL, identity, "", nodeTOML, NodePolicy{
		Restart:     nodeRestartOnFailure,
		MaxRestarts: 1,
		Window:      120 * time.Millisecond,
		Backoff:     40 * time.Millisecond,
		MaxBackoff:  100 * time.Millisecond,
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() {
		t.Fatalf("EnableNodePolicy = %v, %v", enabled, err)
	}
	first := controllerStatus(t, redisURL, identity, "crashy").GetNodeInstance()
	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "first restart", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning() && s.GetNodeInstance() != first
	})
	waitFor(t, "failure counter reset after stable window", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning() && s.GetConsecutiveFailures() == 0
	})
	second := controllerStatus(t, redisURL, identity, "crashy").GetNodeInstance()
	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "restart allowed again after reset", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && (s.GetState() == nodeStateBackoff || s.GetState() == nodeStateRunning)
	})
	waitFor(t, "second restart after reset", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning() && s.GetNodeInstance() != second && s.GetState() == nodeStateRunning
	})
}

func TestNodeRestartNeverAndStopCancelsPendingRestart(t *testing.T) {
	redisURL, identity, stopDaemon := startCrasherDaemon(t)
	defer stopDaemon()
	client := newClientRuntime(t, redisURL, identity)
	nodeTOML := crasherNodeTOML(redisURL, "crashy")

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNodePolicy(ctx, redisURL, identity, "", nodeTOML, NodePolicy{
		Restart: nodeRestartNever,
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() {
		t.Fatalf("EnableNodePolicy = %v, %v", enabled, err)
	}
	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "failed state with restart never", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetState() == nodeStateFailed && !s.GetRunning()
	})
	time.Sleep(120 * time.Millisecond)
	if s := controllerStatus(t, redisURL, identity, "crashy"); s == nil || s.GetState() != nodeStateFailed || s.GetRunning() {
		t.Fatalf("restart=never node changed state = %v", s)
	}

	// Switch to on_failure and stop the node while it is in backoff; the
	// pending restart must be canceled.
	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err = EnableNodePolicy(ctx, redisURL, identity, "crashy", "", NodePolicy{
		Restart:    nodeRestartOnFailure,
		Backoff:    150 * time.Millisecond,
		MaxBackoff: 300 * time.Millisecond,
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() {
		t.Fatalf("re-enable = %v, %v", enabled, err)
	}
	waitFor(t, "node running again", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning()
	})
	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "backoff pending", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetState() == nodeStateBackoff
	})
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	stopped, err := StopNodeAdHoc(stopCtx, redisURL, identity, "crashy")
	stopCancel()
	if err != nil || !stopped.GetOk() {
		t.Fatalf("StopNodeAdHoc in backoff = %v, %v", stopped, err)
	}
	time.Sleep(300 * time.Millisecond)
	if s := controllerStatus(t, redisURL, identity, "crashy"); s == nil || s.GetRunning() || s.GetState() != nodeStateStopped {
		t.Fatalf("status after canceled backoff = %v", s)
	}
}

func TestNodeHelperProcess(_ *testing.T) {
	if os.Getenv("GO_WANT_NODE_HELPER") != "1" {
		return
	}
	factories := map[string]actor.Factory{
		"crasher": func(actor.BuildContext) (actor.Definition, error) {
			return actor.Definition{
				Handler: actor.HandlerFunc(func(context.Context, *actor.Message) error {
					panic("boom")
				}),
			}, nil
		},
		"envprobe": func(bc actor.BuildContext) (actor.Definition, error) {
			if file := bc.Env["PNEUMO_PROBE_FILE"]; file != "" {
				data, err := json.Marshal(map[string]any{"work_dir": bc.WorkDir, "env": bc.Env})
				if err != nil {
					return actor.Definition{}, err
				}
				if err := os.WriteFile(file, data, 0o600); err != nil {
					return actor.Definition{}, err
				}
			}
			return actor.Definition{
				Handler: actor.HandlerFunc(func(context.Context, *actor.Message) error {
					return nil
				}),
			}, nil
		},
	}
	if err := RunNode(context.Background(), NodeOptions{Factories: factories, Logger: quietLogger()}); err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

func probeNodeTOML(redisURL, alias, workDir string, env map[string]string) string {
	return nodeProcessPrefix(redisURL, alias, workDir, env) + `
[[supervisor]]
id = "root"
strategy = "one_for_one"
max_restarts = 5
window = "30s"

[[actor]]
id = "probe"
type = "envprobe"
supervisor = "root"
`
}

type probeResult struct {
	WorkDir string            `json:"work_dir"`
	Env     map[string]string `json:"env"`
}

func waitProbeResult(t *testing.T, path string) probeResult {
	t.Helper()
	var res probeResult
	waitFor(t, "probe result "+path, func() bool {
		raw, err := os.ReadFile(path)
		if err != nil || len(raw) == 0 {
			return false
		}
		return json.Unmarshal(raw, &res) == nil
	})
	return res
}

func TestNodeWorkDirAndEnvFromConfigAndAdHocOverrides(t *testing.T) {
	mr := miniredis.RunT(t)
	redisURL := "redis://" + mr.Addr()
	identity, err := transport.DefaultRedisIdentity(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	stop, _ := startDaemonForTest(t, &HostConfig{RedisURL: redisURL, RedisIdentity: identity})
	defer stop()

	t.Setenv("PNEUMO_TEST_INHERITED", "from-process")
	dirConfig, dirOverride := t.TempDir(), t.TempDir()
	result1 := filepath.Join(t.TempDir(), "probe1.json")
	nodeTOML := probeNodeTOML(redisURL, "probey", dirConfig, map[string]string{
		"FROM_CONFIG":       "yes",
		"SHARED":            "config",
		"PNEUMO_PROBE_FILE": result1,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	resp, err := StartNodeAdHocWithOptions(ctx, &Config{RedisURL: redisURL, RedisIdentity: identity}, nodeTOML, NodeLaunchOptions{
		WorkDir: dirOverride,
		Env: map[string]string{
			"FROM_REQUEST": "yes",
			"SHARED":       "request",
		},
	})
	cancel()
	if err != nil || !resp.GetOk() {
		t.Fatalf("StartNodeAdHocWithOptions = %v, %v", resp, err)
	}
	res := waitProbeResult(t, result1)
	if res.WorkDir != dirOverride {
		t.Fatalf("BuildContext.WorkDir = %q, want %q", res.WorkDir, dirOverride)
	}
	wantEnv := map[string]string{
		"FROM_CONFIG":           "yes",
		"FROM_REQUEST":          "yes",
		"SHARED":                "request",
		"PNEUMO_TEST_INHERITED": "from-process",
	}
	for key, want := range wantEnv {
		if got := res.Env[key]; got != want {
			t.Fatalf("BuildContext.Env[%q] = %q, want %q", key, got, want)
		}
	}

	// Without overrides the node TOML work_dir and [env] are used.
	result2 := filepath.Join(t.TempDir(), "probe2.json")
	configOnly := probeNodeTOML(redisURL, "probey2", dirConfig, map[string]string{
		"FROM_CONFIG":       "yes",
		"SHARED":            "config",
		"PNEUMO_PROBE_FILE": result2,
	})
	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	resp, err = StartNodeAdHocWithOptions(ctx, &Config{RedisURL: redisURL, RedisIdentity: identity}, configOnly, NodeLaunchOptions{})
	cancel()
	if err != nil || !resp.GetOk() {
		t.Fatalf("StartNodeAdHocWithOptions config-only = %v, %v", resp, err)
	}
	res = waitProbeResult(t, result2)
	if res.WorkDir != dirConfig {
		t.Fatalf("BuildContext.WorkDir = %q, want %q", res.WorkDir, dirConfig)
	}
	if res.Env["FROM_CONFIG"] != "yes" || res.Env["SHARED"] != "config" {
		t.Fatalf("BuildContext.Env config-only = %v", res.Env)
	}
}

func TestNodeWorkDirAndEnvPolicyPersistence(t *testing.T) {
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
	dir := t.TempDir()
	resultPath := filepath.Join(t.TempDir(), "persisted.json")
	nodeTOML := probeNodeTOML(redisURL, "persisted", "", map[string]string{
		"PNEUMO_PROBE_FILE": resultPath,
	})

	stop, _ := startDaemonForTest(t, host)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNodePolicy(ctx, redisURL, host.RedisIdentity, "", nodeTOML, NodePolicy{
		WorkDir: dir,
		Env:     map[string]string{"PERSISTED_ENV": "one", "SECOND_ENV": "two"},
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() {
		t.Fatalf("EnableNodePolicy = %v, %v", enabled, err)
	}
	res := waitProbeResult(t, resultPath)
	if res.WorkDir != dir || res.Env["PERSISTED_ENV"] != "one" || res.Env["SECOND_ENV"] != "two" {
		t.Fatalf("first probe = workdir %q env %v", res.WorkDir, res.Env)
	}

	stop()
	_ = os.Remove(resultPath)
	host2, err := LoadHostConfig(hostPath)
	if err != nil {
		t.Fatal(err)
	}
	stop2, _ := startDaemonForTest(t, host2)
	defer stop2()
	res = waitProbeResult(t, resultPath)
	if res.WorkDir != dir || res.Env["PERSISTED_ENV"] != "one" || res.Env["SECOND_ENV"] != "two" {
		t.Fatalf("persisted probe = workdir %q env %v", res.WorkDir, res.Env)
	}
}

func TestNodeWorkDirMustExist(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	_, err := ParseConfig(fmt.Sprintf(`node_id = "n"
redis_url = "redis://127.0.0.1:6379"
metrics_addr = "127.0.0.1:0"
work_dir = %q
`, missing))
	if err == nil {
		t.Fatal("ParseConfig accepted a nonexistent work_dir")
	}
}

func TestNodeUserRequiresRootWhenTowerUnprivileged(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root; privilege-drop path requires a non-root test process to test rejection")
	}
	mr := miniredis.RunT(t)
	redisURL := "redis://" + mr.Addr()
	identity, err := transport.DefaultRedisIdentity(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	stop, _ := startDaemonForTest(t, &HostConfig{RedisURL: redisURL, RedisIdentity: identity})
	defer stop()

	nodeTOML := fmt.Sprintf(`node_id = "nopriv"
executable = %q
args = ["-test.run=TestNodeHelperProcess"]
redis_url = %q
metrics_addr = "127.0.0.1:0"
boot_timeout = "5s"
user = "0"
group = "0"

[env]
GO_WANT_NODE_HELPER = "1"
`, os.Args[0], redisURL)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	resp, err := StartNodeAdHocWithOptions(ctx, &Config{RedisURL: redisURL, RedisIdentity: identity}, nodeTOML, NodeLaunchOptions{})
	cancel()
	if err != nil {
		t.Fatalf("StartNodeAdHocWithOptions transport error: %v", err)
	}
	if resp.GetOk() || !strings.Contains(resp.GetError(), "root is required") {
		t.Fatalf("start response = %v, want root-required rejection", resp)
	}
}
