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
	Registry  *prometheus.Registry
	Requests  *prometheus.CounterVec
	Latency   prometheus.Histogram
	Charges   prometheus.Counter
	Refunds   prometheus.Counter
	Transfers prometheus.Counter
	Webhooks  *prometheus.CounterVec
}

func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	m := &Metrics{Registry: reg}
	m.Requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payments_requests_total",
		Help: "HTTP requests handled by the payments backend.",
	}, []string{"code", "method", "route"})
	m.Latency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "payments_request_duration_seconds",
		Help:    "Payments backend request latency.",
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
	})
	m.Charges = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "payments_charges_total",
		Help: "Successful charges posted to the ledger.",
	})
	m.Refunds = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "payments_refunds_total",
		Help: "Successful refunds posted to the ledger.",
	})
	m.Transfers = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "payments_transfers_total",
		Help: "Successful merchant transfers posted to the ledger.",
	})
	m.Webhooks = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "payments_webhook_deliveries_total",
		Help: "Webhook delivery attempts by result.",
	}, []string{"result"})
	reg.MustRegister(m.Requests, m.Latency, m.Charges, m.Refunds, m.Transfers, m.Webhooks)
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

func (m *Metrics) Observe(route, method string, status int, d time.Duration) {
	m.Requests.WithLabelValues(strconv.Itoa(status), method, route).Inc()
	m.Latency.Observe(d.Seconds())
}
