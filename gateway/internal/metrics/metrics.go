package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	Registry     *prometheus.Registry
	Requests     *prometheus.CounterVec
	Allowed      prometheus.Counter
	Limited      prometheus.Counter
	SpendLimited prometheus.Counter
	Latency      prometheus.Histogram
	AuthFail     prometheus.Counter
	Idempotent   prometheus.Counter
	IdemConflict prometheus.Counter
	FraudFlag    prometheus.Counter
	FraudBlock   prometheus.Counter
}

func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	m := &Metrics{Registry: reg}
	m.Requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_requests_total",
		Help: "Total HTTP requests handled by the payments gateway.",
	}, []string{"code", "method"})
	m.Allowed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "gateway_requests_allowed_total",
		Help: "Requests that passed auth, limits, and fraud checks.",
	})
	m.Limited = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "gateway_requests_limited_total",
		Help: "Requests rejected with HTTP 429 for request-rate limits.",
	})
	m.SpendLimited = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "gateway_spend_limited_total",
		Help: "Requests rejected for merchant spend or velocity limits.",
	})
	m.Latency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "gateway_request_duration_seconds",
		Help:    "Gateway request latency, including upstream time.",
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
	})
	m.AuthFail = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "gateway_auth_failures_total",
		Help: "Requests rejected for missing or invalid API keys.",
	})
	m.Idempotent = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "gateway_idempotent_replays_total",
		Help: "Duplicate POSTs that returned a stored idempotent response.",
	})
	m.IdemConflict = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "gateway_idempotency_conflicts_total",
		Help: "Requests that reused an Idempotency-Key with a different payload.",
	})
	m.FraudFlag = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "gateway_fraud_flags_total",
		Help: "Charges flagged by anomaly rules and still forwarded.",
	})
	m.FraudBlock = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "gateway_fraud_blocks_total",
		Help: "Charges blocked by anomaly rules.",
	})
	reg.MustRegister(m.Requests, m.Allowed, m.Limited, m.SpendLimited, m.Latency, m.AuthFail, m.Idempotent, m.IdemConflict, m.FraudFlag, m.FraudBlock)
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

func (m *Metrics) Observe(method string, status int, d time.Duration) {
	m.Requests.WithLabelValues(strconv.Itoa(status), method).Inc()
	m.Latency.Observe(d.Seconds())
}
