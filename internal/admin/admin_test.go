package admin

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"tierlog/internal/failpoint"
	"tierlog/internal/metrics"
)

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestAdminEndpoints(t *testing.T) {
	reg := metrics.NewRegistry()
	m := metrics.NewController(reg)
	m.RaftState.Set(1)
	fp := failpoint.New()
	var healthErr error
	s, err := Start(Options{Addr: "127.0.0.1:0", Registry: reg, Failpoints: fp, Health: func() error { return healthErr }})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	base := "http://" + s.Addr()

	if code, body := get(t, base+"/metrics"); code != 200 || !strings.Contains(body, "tierlog_raft_state 1") {
		t.Fatalf("metrics: %d %s", code, body)
	}
	if code, _ := get(t, base+"/healthz"); code != 200 {
		t.Fatalf("healthz: %d", code)
	}
	healthErr = errors.New("not ready")
	if code, _ := get(t, base+"/healthz"); code != http.StatusServiceUnavailable {
		t.Fatalf("healthz unhealthy: %d", code)
	}
	req, _ := http.NewRequest(http.MethodPut, base+"/failpoints/"+failpoint.TieredBeforeCommit, strings.NewReader("error"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusNoContent {
		t.Fatalf("put failpoint: %v %v", err, resp)
	}
	if code, body := get(t, base+"/failpoints"); code != 200 || !strings.Contains(body, failpoint.TieredBeforeCommit) {
		t.Fatalf("list failpoints: %d %s", code, body)
	}
}
