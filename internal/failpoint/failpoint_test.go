package failpoint

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestUnarmedIsNoop(t *testing.T) {
	r := New()
	if err := r.Inject("x"); err != nil {
		t.Fatal(err)
	}
	var nilReg *Registry
	if err := nilReg.Inject("x"); err != nil {
		t.Fatal(err)
	}
}

func TestErrorWithCount(t *testing.T) {
	r := New()
	if err := r.Enable("x", "2*error"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := r.Inject("x"); !errors.Is(err, ErrInjected) {
			t.Fatalf("call %d: got %v", i, err)
		}
	}
	if err := r.Inject("x"); err != nil {
		t.Fatalf("count exhausted, got %v", err)
	}
	if r.List()["x"].Hits != 2 {
		t.Fatalf("hits = %d", r.List()["x"].Hits)
	}
}

func TestPauseReleasedByDisable(t *testing.T) {
	r := New()
	_ = r.Enable("p", "pause")
	done := make(chan error)
	go func() { done <- r.Inject("p") }()
	deadline := time.Now().Add(2 * time.Second)
	for r.Waiting("p") != 1 {
		if time.Now().After(deadline) {
			t.Fatal("goroutine never paused")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-done:
		t.Fatal("pause returned early")
	default:
	}
	r.Disable("p")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestSleep(t *testing.T) {
	r := New()
	_ = r.Enable("s", "sleep(30ms)")
	start := time.Now()
	_ = r.Inject("s")
	if time.Since(start) < 25*time.Millisecond {
		t.Fatal("sleep too short")
	}
}

func TestCrashInProcess(t *testing.T) {
	r := New()
	var crashed string
	r.OnCrash = func(name string) { crashed = name }
	_ = r.Enable("c", "crash")
	if err := r.Inject("c"); !errors.Is(err, ErrCrashed) || crashed != "c" {
		t.Fatalf("err=%v crashed=%q", err, crashed)
	}
}

func TestCrashCallsExit(t *testing.T) {
	r := New()
	code := 0
	old := exitFunc
	exitFunc = func(c int) { code = c }
	defer func() { exitFunc = old }()
	_ = r.Enable("c", "crash")
	_ = r.Inject("c")
	if code != 137 {
		t.Fatalf("exit code %d", code)
	}
}

func TestCrashOnceSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	crashes := 0
	for restart := 0; restart < 3; restart++ {
		r := New()
		r.StateDir = dir
		r.OnCrash = func(string) { crashes++ }
		_ = r.EnableList(TieredBeforeCommit + "=crash-once")
		_ = r.Inject(TieredBeforeCommit)
	}
	if crashes != 1 {
		t.Fatalf("crashes = %d, want 1", crashes)
	}
}

func TestEnableListAndBadSpecs(t *testing.T) {
	r := New()
	if err := r.EnableList("a=pause; b=sleep(5ms) ;c=1*crash"); err != nil {
		t.Fatal(err)
	}
	if len(r.List()) != 3 {
		t.Fatalf("list = %v", r.List())
	}
	for _, bad := range []string{"a=explode", "noequals", "a=sleep(x)", "a=-1*error", "a=pause("} {
		if err := New().EnableList(bad); err == nil {
			t.Errorf("%q should fail", bad)
		}
	}
	_ = r.Enable("a", "off")
	if _, ok := r.List()["a"]; ok {
		t.Fatal("off should disarm")
	}
	r.DisableAll()
	if r.armed.Load() != 0 {
		t.Fatal("armed counter not zero")
	}
}

func TestHTTPHandler(t *testing.T) {
	r := New()
	srv := httptest.NewServer(r.Handler())
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/failpoints/"+TieredBeforeLocalDelete, strings.NewReader("error"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusNoContent {
		t.Fatalf("put: %v %v", err, resp)
	}
	if !errors.Is(r.Inject(TieredBeforeLocalDelete), ErrInjected) {
		t.Fatal("not armed via HTTP")
	}
	resp, _ = http.Get(srv.URL + "/failpoints")
	if resp.StatusCode != 200 {
		t.Fatalf("get status %d", resp.StatusCode)
	}
	req, _ = http.NewRequest(http.MethodDelete, srv.URL+"/failpoints/"+TieredBeforeLocalDelete, nil)
	_, _ = http.DefaultClient.Do(req)
	if r.Inject(TieredBeforeLocalDelete) != nil {
		t.Fatal("still armed after DELETE")
	}
	req, _ = http.NewRequest(http.MethodPut, srv.URL+"/failpoints/x", strings.NewReader("bogus"))
	resp, _ = http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad spec status %d", resp.StatusCode)
	}
}
