package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type metrics struct {
	processed  *prometheus.CounterVec
	assigned   *prometheus.GaugeVec
	duplicates prometheus.Counter
	dlt        prometheus.Counter
}

func newMetrics(pod string) *metrics {
	labels := prometheus.Labels{"pod": pod}
	return &metrics{
		processed: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "events_processed_total", Help: "Events written to the sink.", ConstLabels: labels},
			[]string{"partition"}),
		assigned: promauto.NewGaugeVec(prometheus.GaugeOpts{
			Name: "consumer_partition_assigned", Help: "Partitions owned by the consumer.", ConstLabels: labels},
			[]string{"partition"}),
		duplicates: promauto.NewCounter(prometheus.CounterOpts{
			Name: "events_duplicates_total", Help: "Duplicates dropped by the sink.", ConstLabels: labels}),
		dlt: promauto.NewCounter(prometheus.CounterOpts{
			Name: "events_dlt_total", Help: "Events sent to the dead letter topic.", ConstLabels: labels}),
	}
}
