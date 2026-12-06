package observability

import (
	"net/http"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const namespace = "atlas"

// Metrics owns every Prometheus instrument AtlasStream publishes. A dedicated
// registry is used instead of the default one so tests can build isolated
// instances and duplicate registration cannot panic the process.
//
// Label cardinality is deliberately bounded: event IDs, descriptions and raw
// URLs are never used as labels. Event types, sources, API routes and HTTP
// status codes are closed or low-cardinality sets.
type Metrics struct {
	registry *prometheus.Registry

	EventsIngested   *prometheus.CounterVec
	EventsDuplicate  *prometheus.CounterVec
	EventsRejected   *prometheus.CounterVec
	EventsProcessed  *prometheus.CounterVec
	EventsFailed     *prometheus.CounterVec
	EventsRetried    *prometheus.CounterVec
	EventsDead       *prometheus.CounterVec
	Reconciled       prometheus.Counter
	RetentionDeleted *prometheus.CounterVec
	ConnectorPolls   *prometheus.CounterVec
	ConnectorEvents  *prometheus.CounterVec

	ProcessingSeconds *prometheus.HistogramVec
	EndToEndSeconds   prometheus.Histogram

	WorkerBusy      prometheus.Gauge
	WorkerTotal     prometheus.Gauge
	WorkerRestarts  prometheus.Counter
	QueueDepth      prometheus.Gauge
	InFlight        prometheus.Gauge
	JSStreamPending prometheus.Gauge
	JSAckPending    prometheus.Gauge

	ConsumerFetchesDisabled prometheus.Gauge
	WorkersPaused           prometheus.Gauge

	FailureLabActive      prometheus.Gauge
	FailureLabActivations *prometheus.CounterVec

	DBDuration *prometheus.HistogramVec
	DBErrors   *prometheus.CounterVec

	APIRequests *prometheus.CounterVec
	APIDuration *prometheus.HistogramVec
	APIErrors   *prometheus.CounterVec

	buildInfo *prometheus.GaugeVec
}

// NewMetrics builds and registers all instruments.
func NewMetrics(version string) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	m := &Metrics{
		registry: reg,
		EventsIngested: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_ingested_total",
			Help: "Events accepted by the ingestion API and queued for processing.",
		}, []string{"type"}),
		EventsDuplicate: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_duplicate_total",
			Help: "Event submissions that matched an already accepted event.",
		}, []string{"type"}),
		EventsRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_rejected_total",
			Help: "Event submissions rejected before persistence.",
		}, []string{"reason"}),
		EventsProcessed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_processed_total",
			Help: "Events processed and persisted with enrichment.",
		}, []string{"type"}),
		EventsFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_failed_total",
			Help: "Event processing attempts that returned an error.",
		}, []string{"type", "class"}),
		EventsRetried: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_retried_total",
			Help: "Event processing attempts scheduled for redelivery.",
		}, []string{"type"}),
		EventsDead: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_dead_lettered_total",
			Help: "Events moved to the dead letter stream after exhausting attempts.",
		}, []string{"type"}),
		Reconciled: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_republished_total",
			Help: "Accepted but unpublished events republished by the reconciler.",
		}),
		RetentionDeleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "retention_deleted_total",
			Help: "Rows removed by the retention job.",
		}, []string{"kind"}),
		ConnectorPolls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "connector_polls_total",
			Help: "External connector polls by source and outcome.",
		}, []string{"source", "outcome"}),
		ConnectorEvents: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "connector_events_total",
			Help: "Events emitted by external connectors by outcome.",
		}, []string{"source", "outcome"}),
		ProcessingSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "event_processing_duration_seconds",
			Help:    "Time spent processing one event, including enrichment.",
			Buckets: prometheus.DefBuckets,
		}, []string{"type"}),
		EndToEndSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Name: "event_end_to_end_seconds",
			Help:    "Latency from event acceptance to completed enrichment.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300},
		}),
		WorkerBusy: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "worker_busy",
			Help: "Workers currently processing an event.",
		}),
		WorkerTotal: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "workers",
			Help: "Configured worker goroutines.",
		}),
		WorkerRestarts: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "worker_restarts_total",
			Help: "Worker goroutines restarted by the supervisor after termination.",
		}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "queue_depth",
			Help: "Deliveries buffered in the in-process worker queue.",
		}),
		InFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "events_in_flight",
			Help: "Events currently held by a worker.",
		}),
		JSStreamPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "jetstream_pending",
			Help: "Messages waiting to be delivered to the durable consumer.",
		}),
		JSAckPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "jetstream_ack_pending",
			Help: "Messages delivered but not yet acknowledged.",
		}),
		ConsumerFetchesDisabled: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "consumer_fetches_disabled",
			Help: "1 when the failure lab has paused JetStream fetches.",
		}),
		WorkersPaused: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "workers_paused",
			Help: "1 when the failure lab has paused the worker pool.",
		}),
		FailureLabActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "failure_lab_active",
			Help: "1 while a failure-lab fault is active.",
		}),
		FailureLabActivations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "failure_lab_activations_total",
			Help: "Failure-lab faults activated by mode.",
		}, []string{"mode"}),
		DBDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "db_operation_duration_seconds",
			Help:    "PostgreSQL query latency by operation.",
			Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"operation"}),
		DBErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "db_errors_total",
			Help: "Failed PostgreSQL queries by operation.",
		}, []string{"operation"}),
		APIRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "api_requests_total",
			Help: "HTTP requests handled by the API.",
		}, []string{"method", "route", "status"}),
		APIDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "api_request_duration_seconds",
			Help:    "HTTP request latency by method and route.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "route"}),
		APIErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "api_errors_total",
			Help: "HTTP responses with a 4xx or 5xx status by route.",
		}, []string{"route", "status"}),
		buildInfo: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "build_info",
			Help: "Build information exposed as a labelled gauge.",
		}, []string{"version"}),
	}

	reg.MustRegister(
		m.EventsIngested, m.EventsDuplicate, m.EventsRejected, m.EventsProcessed,
		m.EventsFailed, m.EventsRetried, m.EventsDead, m.Reconciled, m.RetentionDeleted,
		m.ConnectorPolls, m.ConnectorEvents,
		m.ProcessingSeconds, m.EndToEndSeconds,
		m.WorkerBusy, m.WorkerTotal, m.WorkerRestarts, m.QueueDepth, m.InFlight,
		m.JSStreamPending, m.JSAckPending,
		m.ConsumerFetchesDisabled, m.WorkersPaused,
		m.FailureLabActive, m.FailureLabActivations,
		m.DBDuration, m.DBErrors,
		m.APIRequests, m.APIDuration, m.APIErrors, m.buildInfo,
	)
	m.buildInfo.WithLabelValues(version).Set(1)
	return m
}

// Handler returns the Prometheus scrape handler for this registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		ErrorHandling: promhttp.ContinueOnError,
	})
}

// Registry exposes the underlying registry, used by tests.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.registry
}

// NormalizeRoute keeps label values bounded when a request did not match a
// registered chi route (for example a 404 on an arbitrary path).
func NormalizeRoute(route string) string {
	if route == "" {
		return "unmatched"
	}
	route = strings.TrimSuffix(route, "/")
	if route == "" {
		return "/"
	}
	return route
}
