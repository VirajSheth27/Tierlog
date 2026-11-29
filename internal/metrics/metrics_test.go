package metrics

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestBrokerMetricsRegisterAndExpose(t *testing.T) {
	reg := NewRegistry()
	m := NewBroker(reg)
	m.FetchBytes.WithLabelValues("orders", SourceLocal, KindReplica).Add(100)
	m.PartitionLeaderEpoch.WithLabelValues("orders", P(0)).Set(3)
	m.StorageBytes.WithLabelValues("orders", P(0), TierRemote).Set(42)

	if got := testutil.ToFloat64(m.FetchBytes.WithLabelValues("orders", SourceLocal, KindReplica)); got != 100 {
		t.Fatalf("fetch bytes = %v", got)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, f := range families {
		names[f.GetName()] = true
	}
	for _, want := range []string{"tierlog_fetch_bytes_total", "tierlog_partition_leader_epoch", "tierlog_storage_bytes"} {
		if !names[want] {
			t.Errorf("missing %s", want)
		}
	}
	m.ForgetPartition("orders", 0)
	if n := testutil.CollectAndCount(m.PartitionLeaderEpoch); n != 0 {
		t.Fatalf("series left after ForgetPartition: %d", n)
	}
}

func TestControllerMetrics(t *testing.T) {
	reg := NewRegistry()
	m := NewController(reg)
	m.RaftTerm.Set(7)
	err := testutil.CollectAndCompare(m.RaftTerm, strings.NewReader(`
# HELP tierlog_raft_term Current Raft term.
# TYPE tierlog_raft_term gauge
tierlog_raft_term 7
`))
	if err != nil {
		t.Fatal(err)
	}
}
