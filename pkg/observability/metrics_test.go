package observability

import (
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	towerpb "pneumo/pkg/pb/tower"
)

func familyByName(t *testing.T, mf []*dto.MetricFamily) map[string]*dto.MetricFamily {
	t.Helper()
	out := make(map[string]*dto.MetricFamily, len(mf))
	for _, f := range mf {
		out[f.GetName()] = f
	}
	return out
}

func labelsOf(m *dto.Metric) map[string]string {
	out := make(map[string]string, len(m.GetLabel()))
	for _, l := range m.GetLabel() {
		out[l.GetName()] = l.GetValue()
	}
	return out
}

func TestMetricsUseLowCardinalityLabels(t *testing.T) {
	m := NewMetrics("node-a")
	m.MailboxDepthChanged("node-a", "worker", 3)
	m.MailboxDepthChanged("node-a", "worker", -1)
	m.MessageProcessed("node-a", "worker", "pneumo.pipeline.v1.TaskEvent", 10*time.Millisecond)
	m.ActorRestarted("node-a", "worker", "panic")
	m.TransportSent("node-a", "redis")

	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	families := familyByName(t, mfs)
	required := []string{
		"pneumo_mailbox_depth",
		"pneumo_messages_processed_total",
		"pneumo_message_processing_seconds",
		"pneumo_actor_restarts_total",
		"pneumo_transport_messages_sent_total",
	}
	for _, name := range required {
		if _, ok := families[name]; !ok {
			t.Fatalf("metric %s not exposed", name)
		}
	}

	for name, f := range families {
		for _, metric := range f.GetMetric() {
			labels := labelsOf(metric)
			for _, forbidden := range []string{"actor_id", "epoch"} {
				if _, ok := labels[forbidden]; ok {
					t.Fatalf("metric %s has forbidden label %q: %v", name, forbidden, labels)
				}
			}
		}
	}

	depth := families["pneumo_mailbox_depth"].GetMetric()[0]
	if got := depth.GetGauge().GetValue(); got != 2 {
		t.Fatalf("depth gauge = %v, want 2", got)
	}
	if got := labelsOf(depth)["actor_type"]; got != "worker" {
		t.Fatalf("depth actor_type = %q", got)
	}

	processed := families["pneumo_messages_processed_total"].GetMetric()[0]
	if got := processed.GetCounter().GetValue(); got != 1 {
		t.Fatalf("processed counter = %v, want 1", got)
	}
	procLabels := labelsOf(processed)
	if procLabels["node_id"] != "node-a" || procLabels["actor_type"] != "worker" || procLabels["msg_type"] != "pneumo.pipeline.v1.TaskEvent" {
		t.Fatalf("processed labels = %v", procLabels)
	}

	hist := families["pneumo_message_processing_seconds"].GetMetric()[0]
	if got := hist.GetHistogram().GetSampleCount(); got != 1 {
		t.Fatalf("histogram count = %d, want 1", got)
	}

	restarts := families["pneumo_actor_restarts_total"].GetMetric()[0]
	if got := labelsOf(restarts)["reason"]; got != "panic" {
		t.Fatalf("restart reason = %q", got)
	}
	if got := restarts.GetCounter().GetValue(); got != 1 {
		t.Fatalf("restart counter = %v, want 1", got)
	}

	sent := families["pneumo_transport_messages_sent_total"].GetMetric()
	foundQuic := false
	for _, metric := range sent {
		labels := labelsOf(metric)
		if labels["mode"] == "redis" {
			foundQuic = metric.GetCounter().GetValue() == 1
		}
	}
	if !foundQuic {
		t.Fatalf("redis transport counter missing or wrong: %v", sent)
	}
}

func TestEventBusNeverBlocksOnSlowSubscriber(t *testing.T) {
	bus := NewEventBus()
	id, ch := bus.Subscribe(1)
	for i := 0; i < 5; i++ {
		bus.Publish(&towerpb.TowerEvent{Event: &towerpb.TowerEvent_TransportMode{
			TransportMode: &towerpb.TransportMode{NodeId: "n", Mode: "redis"},
		}})
	}
	if _, ok := <-ch; !ok {
		t.Fatal("subscriber channel closed unexpectedly")
	}
	// Only one buffered event survives; publishing did not block or panic.
	bus.Unsubscribe(id)
	if _, ok := <-ch; ok {
		t.Fatal("unsubscribe did not close the subscription channel")
	}
	bus.Close()
	bus.Close()
	_, closedCh := bus.Subscribe(1)
	if _, ok := <-closedCh; ok {
		t.Fatal("subscribe after close returned an open channel")
	}
}
