// Package metrics defines the Prometheus metrics exported by brokers and
// controllers. Every metric name is prefixed with "tierlog_".
//
// Each node creates its own prometheus.Registry so that several simulated nodes
// can live in one test process without colliding.
package metrics

import (
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

const namespace = "tierlog"

// Label values.
const (
	SourceLocal  = "local"
	SourceRemote = "remote"

	KindReplica  = "replica"
	KindConsumer = "consumer"

	TierLocal  = "local"
	TierRemote = "remote"

	ResultSuccess          = "success"
	ResultError            = "error"
	ResultAlreadyCommitted = "already_committed"
)

// NewRegistry returns a registry preloaded with Go runtime and process collectors.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}

// P formats a partition number as a label value.
func P(partition int32) string { return strconv.Itoa(int(partition)) }

// latencyBuckets span 100µs .. ~13s.
var latencyBuckets = prometheus.ExponentialBuckets(0.0001, 2, 18)

// Broker holds every broker metric.
type Broker struct {
	ProduceRecords *prometheus.CounterVec   // topic
	ProduceBytes   *prometheus.CounterVec   // topic
	FetchBytes     *prometheus.CounterVec   // topic, source, kind
	ProduceLatency *prometheus.HistogramVec // acks
	FetchLatency   *prometheus.HistogramVec // source

	PartitionLeaderEpoch     *prometheus.GaugeVec   // topic, partition
	PartitionISRSize         *prometheus.GaugeVec   // topic, partition
	PartitionUnderReplicated *prometheus.GaugeVec   // topic, partition
	PartitionHW              *prometheus.GaugeVec   // topic, partition
	PartitionLEO             *prometheus.GaugeVec   // topic, partition
	ReplicaLagOffsets        *prometheus.GaugeVec   // topic, partition, replica
	LeaderChanges            *prometheus.CounterVec // topic, partition
	ReplicaFetchedBytes      *prometheus.CounterVec // topic, partition (follower side)

	StorageBytes *prometheus.GaugeVec // topic, partition, tier
	Segments     *prometheus.GaugeVec // topic, partition, tier

	TieredUploads          *prometheus.CounterVec // result
	TieredUploadSeconds    prometheus.Histogram
	TieredUploadBytes      prometheus.Counter
	LocalSegmentDeletes    prometheus.Counter
	RemoteCacheHits        prometheus.Counter
	RemoteCacheMisses      prometheus.Counter
	RecoveryTruncatedBytes prometheus.Counter
}

// NewBroker creates and registers the broker metrics on reg.
func NewBroker(reg prometheus.Registerer) *Broker {
	tp := []string{"topic", "partition"}
	m := &Broker{
		ProduceRecords: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "produce_records_total", Help: "Records appended as leader.",
		}, []string{"topic"}),
		ProduceBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "produce_bytes_total", Help: "Record batch bytes appended as leader.",
		}, []string{"topic"}),
		FetchBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "fetch_bytes_total",
			Help: "Bytes returned by Fetch. source=local|remote, kind=replica|consumer.",
		}, []string{"topic", "source", "kind"}),
		ProduceLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "produce_latency_seconds", Help: "Produce request latency by acks setting.",
			Buckets: latencyBuckets,
		}, []string{"acks"}),
		FetchLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "fetch_latency_seconds", Help: "Fetch latency by data source.",
			Buckets: latencyBuckets,
		}, []string{"source"}),
		PartitionLeaderEpoch: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "partition_leader_epoch", Help: "Leader epoch known by this broker.",
		}, tp),
		PartitionISRSize: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "partition_isr_size", Help: "ISR size (reported by the leader).",
		}, tp),
		PartitionUnderReplicated: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "partition_under_replicated", Help: "1 if ISR is smaller than the replica set (leader only).",
		}, tp),
		PartitionHW: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "partition_hw", Help: "High watermark.",
		}, tp),
		PartitionLEO: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "partition_leo", Help: "Log end offset.",
		}, tp),
		ReplicaLagOffsets: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "replica_lag_offsets", Help: "Leader LEO minus follower LEO (leader only).",
		}, []string{"topic", "partition", "replica"}),
		LeaderChanges: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "leader_changes_total", Help: "Leader changes observed for a partition.",
		}, tp),
		ReplicaFetchedBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "replica_fetched_bytes_total", Help: "Bytes this broker copied from leaders as a follower.",
		}, tp),
		StorageBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "storage_bytes", Help: "Bytes stored per tier. tier=local|remote.",
		}, []string{"topic", "partition", "tier"}),
		Segments: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "segments", Help: "Segments per tier.",
		}, []string{"topic", "partition", "tier"}),
		TieredUploads: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "tiered_uploads_total", Help: "Segment uploads by result.",
		}, []string{"result"}),
		TieredUploadSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Name: "tiered_upload_seconds", Help: "Time to upload and commit one segment.",
			Buckets: latencyBuckets,
		}),
		TieredUploadBytes: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "tiered_upload_bytes_total", Help: "Bytes uploaded to object storage.",
		}),
		LocalSegmentDeletes: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "local_segment_deletes_total", Help: "Local segments deleted after tiering.",
		}),
		RemoteCacheHits: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "remote_cache_hits_total", Help: "Remote chunk reads served from the local cache.",
		}),
		RemoteCacheMisses: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "remote_cache_misses_total", Help: "Remote chunk reads fetched from object storage.",
		}),
		RecoveryTruncatedBytes: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "recovery_truncated_bytes_total", Help: "Bytes truncated by crash recovery.",
		}),
	}
	reg.MustRegister(
		m.ProduceRecords, m.ProduceBytes, m.FetchBytes, m.ProduceLatency, m.FetchLatency,
		m.PartitionLeaderEpoch, m.PartitionISRSize, m.PartitionUnderReplicated, m.PartitionHW,
		m.PartitionLEO, m.ReplicaLagOffsets, m.LeaderChanges, m.ReplicaFetchedBytes, m.StorageBytes, m.Segments,
		m.TieredUploads, m.TieredUploadSeconds, m.TieredUploadBytes, m.LocalSegmentDeletes,
		m.RemoteCacheHits, m.RemoteCacheMisses, m.RecoveryTruncatedBytes,
	)
	return m
}

// ForgetPartition removes all per-partition series (when a replica is removed).
func (m *Broker) ForgetPartition(topic string, partition int32) {
	l := prometheus.Labels{"topic": topic, "partition": P(partition)}
	for _, v := range []*prometheus.GaugeVec{
		m.PartitionLeaderEpoch, m.PartitionISRSize, m.PartitionUnderReplicated,
		m.PartitionHW, m.PartitionLEO, m.ReplicaLagOffsets, m.StorageBytes, m.Segments,
	} {
		v.DeletePartialMatch(l)
	}
}

// ForgetLeaderSeries removes the series only a partition leader reports
// (ISR size, under-replication, replica lag, remote tier sizes).
func (m *Broker) ForgetLeaderSeries(topic string, partition int32) {
	l := prometheus.Labels{"topic": topic, "partition": P(partition)}
	m.PartitionISRSize.Delete(l)
	m.PartitionUnderReplicated.Delete(l)
	m.ReplicaLagOffsets.DeletePartialMatch(l)
	m.StorageBytes.Delete(prometheus.Labels{"topic": topic, "partition": P(partition), "tier": TierRemote})
	m.Segments.Delete(prometheus.Labels{"topic": topic, "partition": P(partition), "tier": TierRemote})
}

// BrokerMetricNames lists every broker metric (documented in the README).
func BrokerMetricNames() []string {
	return []string{
		"tierlog_produce_records_total", "tierlog_produce_bytes_total", "tierlog_fetch_bytes_total",
		"tierlog_produce_latency_seconds", "tierlog_fetch_latency_seconds",
		"tierlog_partition_leader_epoch", "tierlog_partition_isr_size", "tierlog_partition_under_replicated",
		"tierlog_partition_hw", "tierlog_partition_leo", "tierlog_replica_lag_offsets", "tierlog_leader_changes_total",
		"tierlog_replica_fetched_bytes_total", "tierlog_storage_bytes", "tierlog_segments",
		"tierlog_tiered_uploads_total", "tierlog_tiered_upload_seconds", "tierlog_tiered_upload_bytes_total",
		"tierlog_local_segment_deletes_total", "tierlog_remote_cache_hits_total", "tierlog_remote_cache_misses_total",
		"tierlog_recovery_truncated_bytes_total",
	}
}

// ControllerMetricNames lists every controller metric (documented in the README).
func ControllerMetricNames() []string {
	return []string{
		"tierlog_raft_state", "tierlog_raft_term", "tierlog_raft_commit_seconds", "tierlog_controller_metadata_version",
		"tierlog_brokers_alive", "tierlog_elections_total", "tierlog_offline_partitions",
		"tierlog_remote_segments_committed_total", "tierlog_orphans_deleted_total",
		"tierlog_remote_segments_retention_deleted_total",
	}
}

// Controller holds every controller metric.
type Controller struct {
	RaftState                      prometheus.Gauge // 1 if leader
	RaftTerm                       prometheus.Gauge
	RaftCommitSeconds              prometheus.Histogram
	MetadataVersion                prometheus.Gauge
	BrokersAlive                   prometheus.Gauge
	Elections                      prometheus.Counter
	OfflinePartitions              prometheus.Gauge
	RemoteSegmentsCommitted        prometheus.Counter
	OrphansDeleted                 prometheus.Counter
	RemoteSegmentsRetentionDeleted prometheus.Counter
}

// NewController creates and registers controller metrics on reg.
func NewController(reg prometheus.Registerer) *Controller {
	m := &Controller{
		RaftState: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "raft_state", Help: "1 if this controller is the Raft leader, else 0.",
		}),
		RaftTerm: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "raft_term", Help: "Current Raft term.",
		}),
		RaftCommitSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Name: "raft_commit_seconds", Help: "Time for a proposed command to be committed and applied.",
			Buckets: latencyBuckets,
		}),
		MetadataVersion: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "controller_metadata_version", Help: "Metadata version applied by this controller.",
		}),
		BrokersAlive: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "brokers_alive", Help: "Registered, unfenced brokers.",
		}),
		Elections: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "elections_total", Help: "Partition leader elections performed.",
		}),
		OfflinePartitions: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "offline_partitions", Help: "Partitions without a leader.",
		}),
		RemoteSegmentsCommitted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "remote_segments_committed_total", Help: "Remote segments recorded in metadata.",
		}),
		OrphansDeleted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "orphans_deleted_total", Help: "Unreferenced remote objects deleted.",
		}),
		RemoteSegmentsRetentionDeleted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "remote_segments_retention_deleted_total", Help: "Remote segments removed by retention.",
		}),
	}
	reg.MustRegister(m.RaftState, m.RaftTerm, m.RaftCommitSeconds, m.MetadataVersion, m.BrokersAlive,
		m.Elections, m.OfflinePartitions, m.RemoteSegmentsCommitted, m.OrphansDeleted, m.RemoteSegmentsRetentionDeleted)
	return m
}
