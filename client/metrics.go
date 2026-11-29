package client

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"
)

// Register registers c on reg, reusing an identical collector that is
// already registered (so several clients can share one registry). With a nil
// reg the collector is returned unregistered and still works.
func Register[T prometheus.Collector](reg prometheus.Registerer, c T) T {
	if reg == nil {
		return c
	}
	if err := reg.Register(c); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(T); ok {
				return existing
			}
		}
	}
	return c
}

// ProducerMetrics are exported by the producer library when the caller passes
// a registerer (e.g. a load generator serving /metrics).
type ProducerMetrics struct {
	RecordsSent prometheus.Counter
	Retries     prometheus.Counter
	Errors      *prometheus.CounterVec // code
}

// NewProducerMetrics creates producer metrics registered on reg (may be nil).
func NewProducerMetrics(reg prometheus.Registerer) *ProducerMetrics {
	return &ProducerMetrics{
		RecordsSent: Register(reg, prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "tierlog", Name: "producer_records_sent_total", Help: "Records acknowledged by brokers.",
		})),
		Retries: Register(reg, prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "tierlog", Name: "producer_retries_total", Help: "Produce requests retried after an error.",
		})),
		Errors: Register(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "tierlog", Name: "producer_errors_total", Help: "Records that failed permanently, by error code.",
		}, []string{"code"})),
	}
}

// ConsumerMetrics are exported by the consumer library when the caller passes
// a registerer.
type ConsumerMetrics struct {
	Lag             *prometheus.GaugeVec // topic, partition
	RecordsConsumed *prometheus.CounterVec
}

// NewConsumerMetrics creates consumer metrics registered on reg (may be nil).
func NewConsumerMetrics(reg prometheus.Registerer) *ConsumerMetrics {
	return &ConsumerMetrics{
		Lag: Register(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "tierlog", Name: "consumer_lag", Help: "High watermark minus the consumer position.",
		}, []string{"topic", "partition"})),
		RecordsConsumed: Register(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "tierlog", Name: "consumer_records_total", Help: "Records returned by Poll.",
		}, []string{"topic"})),
	}
}
