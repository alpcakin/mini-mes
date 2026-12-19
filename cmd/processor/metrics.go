package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/alpcakin/mini-mes/internal/breaker"
)

var (
	eventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "mes_processor_events_total",
		Help: "Station events handled by the processor, by result: applied, duplicate or rejected.",
	}, []string{"result"})
	retriesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "mes_processor_retries_total",
		Help: "Tries that failed because the database or the WMS did not answer.",
	})
	applyDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "mes_processor_apply_seconds",
		Help:    "Time to apply one event, with the WMS check.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
	})
	reportsSent = promauto.NewCounter(prometheus.CounterOpts{
		Name: "mes_outbox_reports_sent_total",
		Help: "Production reports that the order system accepted.",
	})
	reportsUnsent = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "mes_outbox_unsent_reports",
		Help: "Production reports that wait in the outbox.",
	})
)

// registerBreakerGauge shows the state of the WMS circuit breaker: the
// series with the current state has the value 1.
func registerBreakerGauge(state func() string) {
	for _, s := range []string{breaker.Closed, breaker.Open, breaker.HalfOpen} {
		promauto.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "mes_wms_breaker_state",
			Help:        "State of the circuit breaker in front of the WMS.",
			ConstLabels: prometheus.Labels{"state": s},
		}, func() float64 {
			if state() == s {
				return 1
			}
			return 0
		})
	}
}
