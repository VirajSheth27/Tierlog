package config

import (
	"testing"
	"time"
)

func TestEnvName(t *testing.T) {
	if got := EnvName("replica-lag-time-max"); got != "TIERLOG_REPLICA_LAG_TIME_MAX" {
		t.Fatalf("got %s", got)
	}
}

func TestBrokerDefaults(t *testing.T) {
	c, err := ParseBroker([]string{"--id", "1"})
	if err != nil {
		t.Fatal(err)
	}
	if c.SessionTimeout != 6*time.Second || c.HeartbeatInterval != time.Second ||
		c.ReplicaLagTimeMax != 10*time.Second || c.SegmentBytes != 1<<20 ||
		c.LocalRetention != 60*time.Second {
		t.Fatalf("unexpected defaults: %+v", c)
	}
	if c.AdvertisedAddr != c.ListenAddr {
		t.Fatalf("advertised addr should default to listen addr")
	}
}

func TestEnvOverridesDefaultAndFlagOverridesEnv(t *testing.T) {
	t.Setenv("TIERLOG_SESSION_TIMEOUT", "3s")
	t.Setenv("TIERLOG_SEGMENT_BYTES", "4096")
	t.Setenv("TIERLOG_LOCAL_RETENTION", "1500") // bare number = milliseconds
	t.Setenv("TIERLOG_CONTROLLERS", "a:1, b:2")
	c, err := ParseBroker([]string{"--id", "2", "--segment-bytes", "8192"})
	if err != nil {
		t.Fatal(err)
	}
	if c.SessionTimeout != 3*time.Second {
		t.Errorf("session timeout from env: got %s", c.SessionTimeout)
	}
	if c.SegmentBytes != 8192 {
		t.Errorf("flag should win over env: got %d", c.SegmentBytes)
	}
	if c.LocalRetention != 1500*time.Millisecond {
		t.Errorf("local retention: got %s", c.LocalRetention)
	}
	if len(c.ControllerAddrs) != 2 || c.ControllerAddrs[1] != "b:2" {
		t.Errorf("controllers: got %v", c.ControllerAddrs)
	}
}

func TestBadEnvValueIsReported(t *testing.T) {
	t.Setenv("TIERLOG_SEGMENT_BYTES", "lots")
	if _, err := ParseBroker([]string{"--id", "1"}); err == nil {
		t.Fatal("expected error for bad env value")
	}
}

func TestBrokerValidation(t *testing.T) {
	if _, err := ParseBroker(nil); err == nil {
		t.Fatal("missing id should fail")
	}
	if _, err := ParseBroker([]string{"--id", "1", "--session-timeout", "1s", "--heartbeat-interval", "2s"}); err == nil {
		t.Fatal("session timeout <= heartbeat should fail")
	}
}

func TestControllerPeers(t *testing.T) {
	c, err := ParseController([]string{"--node-id", "c1", "--peers", "c1=h1:9094=h1:9093,c2=h2:9094=h2:9093"})
	if err != nil {
		t.Fatal(err)
	}
	peers, err := ParsePeers(c.Peers)
	if err != nil || len(peers) != 2 || peers[1].GRPCAddr != "h2:9093" {
		t.Fatalf("peers=%v err=%v", peers, err)
	}
	if _, err := ParseController([]string{"--node-id", "c1", "--peers", "bad"}); err == nil {
		t.Fatal("bad peer should fail")
	}
}
