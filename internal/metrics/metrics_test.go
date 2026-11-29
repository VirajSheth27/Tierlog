package metrics

import (
	"regexp"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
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

// registeredNames returns the metric names a collector set describes.
func registeredNames(t *testing.T, register func(prometheus.Registerer)) map[string]bool {
	t.Helper()
	reg := prometheus.NewRegistry()
	register(reg)
	ch := make(chan *prometheus.Desc, 256)
	go func() {
		reg.Describe(ch)
		close(ch)
	}()
	re := regexp.MustCompile(`fqName: "([^"]+)"`)
	names := map[string]bool{}
	for d := range ch {
		if m := re.FindStringSubmatch(d.String()); m != nil {
			names[m[1]] = true
		}
	}
	return names
}

func TestDocumentedMetricNamesMatchRegistered(t *testing.T) {
	check := func(kind string, got map[string]bool, documented []string) {
		want := map[string]bool{}
		for _, n := range documented {
			want[n] = true
			if !got[n] {
				t.Errorf("%s metric %s is documented but not registered", kind, n)
			}
		}
		for n := range got {
			if !want[n] {
				t.Errorf("%s metric %s is registered but missing from the documented list", kind, n)
			}
		}
	}
	check("broker", registeredNames(t, func(r prometheus.Registerer) { NewBroker(r) }), BrokerMetricNames())
	check("controller", registeredNames(t, func(r prometheus.Registerer) { NewController(r) }), ControllerMetricNames())
}

func TestForgetLeaderSeries(t *testing.T) {
	m := NewBroker(prometheus.NewRegistry())
	m.PartitionISRSize.WithLabelValues("t", "0").Set(3)
	m.ReplicaLagOffsets.WithLabelValues("t", "0", "2").Set(5)
	m.StorageBytes.WithLabelValues("t", "0", TierRemote).Set(1)
	m.StorageBytes.WithLabelValues("t", "0", TierLocal).Set(1)
	m.ForgetLeaderSeries("t", 0)
	if testutil.CollectAndCount(m.PartitionISRSize) != 0 || testutil.CollectAndCount(m.ReplicaLagOffsets) != 0 {
		t.Fatal("leader series not removed")
	}
	if testutil.CollectAndCount(m.StorageBytes) != 1 {
		t.Fatal("local storage series must stay")
	}
}
