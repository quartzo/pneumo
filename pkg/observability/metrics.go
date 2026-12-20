// Package observability exposes low-cardinality Prometheus metrics and the
// Tower event fan-out. Actor IDs and Epochs are deliberately absent from
// metric labels.
package observability

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics implements actor.Metrics and owns a private Prometheus registry so
// multiple nodes can run in one test process.
type Metrics struct {
	registry *prometheus.Registry

	depth     *prometheus.GaugeVec
	processed *prometheus.CounterVec
	latency   *prometheus.HistogramVec
	restarts  *prometheus.CounterVec
	sent      *prometheus.CounterVec
}

func NewMetrics(nodeID string) *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		registry: reg,
		depth: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pneumo_mailbox_depth",
			Help: "Current number of queued messages, summed over actor instances of a type.",
		}, []string{"node_id", "actor_type"}),
		processed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pneumo_messages_processed_total",
			Help: "Messages handled by an actor loop, including handlers that returned an error or panicked.",
		}, []string{"node_id", "actor_type", "msg_type"}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "pneumo_message_processing_seconds",
			Help:    "Time spent handling one message.",
			Buckets: prometheus.DefBuckets,
		}, []string{"node_id", "actor_type"}),
		restarts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pneumo_actor_restarts_total",
			Help: "Actor incarnations restarted by a supervisor.",
		}, []string{"node_id", "actor_type", "reason"}),
		sent: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pneumo_transport_messages_sent_total",
			Help: "Messages dispatched by transport mode (local fast path or network).",
		}, []string{"node_id", "mode"}),
	}
	reg.MustRegister(m.depth, m.processed, m.latency, m.restarts, m.sent)
	// Pre-create the node's constant labels so they are visible before the
	// first event without introducing actor identifiers.
	m.sent.WithLabelValues(nodeID, "in_memory")
	return m
}

func (m *Metrics) MailboxDepthChanged(nodeID, actorType string, delta int) {
	if delta != 0 {
		m.depth.WithLabelValues(nodeID, actorType).Add(float64(delta))
	}
}

func (m *Metrics) MessageProcessed(nodeID, actorType, msgType string, took time.Duration) {
	m.processed.WithLabelValues(nodeID, actorType, msgType).Inc()
	m.latency.WithLabelValues(nodeID, actorType).Observe(took.Seconds())
}

func (m *Metrics) ActorRestarted(nodeID, actorType, reason string) {
	m.restarts.WithLabelValues(nodeID, actorType, reason).Inc()
}

func (m *Metrics) TransportSent(nodeID, mode string) {
	m.sent.WithLabelValues(nodeID, mode).Inc()
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) Registry() *prometheus.Registry { return m.registry }
