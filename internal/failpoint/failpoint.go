// Package failpoint provides named injection points that tests can arm to
// pause, delay, fail or crash a process at precise moments.
//
// Code calls Inject at the interesting spot:
//
//	if err := fp.Inject(failpoint.TieredBeforeCommit); err != nil {
//	    return err // injected error, or an in-process "crash"
//	}
//
// When no failpoint is armed, Inject costs a single atomic load.
//
// Spec grammar (used by the env var, HTTP API and CLI):
//
//	[N*]action[(arg)]
//
//	off                  disarm
//	pause                block until the failpoint is disarmed or re-armed
//	sleep(500ms)          delay, then continue
//	error                return ErrInjected
//	crash                exit the process immediately with code 137 (like SIGKILL)
//	crash-once           crash, but only the first time across restarts (needs a state dir)
//	crash-lose-unflushed crash, but first let the caller drop any state it has
//	                     not yet fsynced (see Registry.InjectCrash)
//
// The optional N* prefix limits how many times the action fires, e.g. "1*error".
// Several failpoints are armed at once with "name=spec;name2=spec2".
package failpoint

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Well-known failpoint names.
const (
	// TieredBeforeCommit fires after a segment's objects are uploaded and
	// before the upload is recorded in the controller.
	TieredBeforeCommit = "tiered.before-commit"
	// TieredBeforeLocalDelete fires right before a tiered local segment is unlinked.
	TieredBeforeLocalDelete = "tiered.before-local-delete"
	// TieredAfterUploadBeforeIndex fires between the .index and .log uploads.
	TieredAfterUploadBeforeIndex = "tiered.after-upload-before-index"
	// StorageAfterAppendBeforeFsync fires after a batch is written, before fsync.
	StorageAfterAppendBeforeFsync = "storage.after-append-before-fsync"
	// ReplicationBeforeHWAdvance fires before the leader advances its high watermark.
	ReplicationBeforeHWAdvance = "replication.before-hw-advance"
	// ControllerBeforeApplyFence fires on the controller leader before it
	// proposes fencing a dead broker.
	ControllerBeforeApplyFence = "controller.before-apply-fence"
	// ReplicationDropFetch makes a leader drop replica fetches (simulated isolation).
	ReplicationDropFetch = "replication.drop-fetch"
	// BrokerDropControllerRPC makes a broker fail all controller RPCs (simulated isolation).
	BrokerDropControllerRPC = "broker.drop-controller-rpc"
)

// KnownNames lists every failpoint compiled into TierLog.
func KnownNames() []string {
	return []string{
		TieredBeforeCommit, TieredBeforeLocalDelete, TieredAfterUploadBeforeIndex,
		StorageAfterAppendBeforeFsync, ReplicationBeforeHWAdvance,
		ControllerBeforeApplyFence, ReplicationDropFetch, BrokerDropControllerRPC,
	}
}

var (
	// ErrInjected is returned by Inject for the "error" action.
	ErrInjected = errors.New("failpoint: injected error")
	// ErrCrashed is returned by Inject when a crash was simulated in-process
	// (Registry.OnCrash set). The caller must abandon the operation.
	ErrCrashed = errors.New("failpoint: simulated crash")
)

type actionKind int

const (
	actOff actionKind = iota
	actPause
	actSleep
	actError
	actCrash
	actCrashOnce
	actCrashLoseUnflushed
)

type spec struct {
	kind  actionKind
	arg   time.Duration
	count int // remaining firings; -1 = unlimited
	raw   string
}

func parseSpec(s string) (spec, error) {
	raw := strings.TrimSpace(s)
	sp := spec{count: -1, raw: raw}
	rest := raw
	if i := strings.Index(rest, "*"); i >= 0 {
		n, err := strconv.Atoi(strings.TrimSpace(rest[:i]))
		if err != nil || n < 0 {
			return sp, fmt.Errorf("bad count in %q", raw)
		}
		sp.count = n
		rest = strings.TrimSpace(rest[i+1:])
	}
	name, arg := rest, ""
	if i := strings.Index(rest, "("); i >= 0 {
		if !strings.HasSuffix(rest, ")") {
			return sp, fmt.Errorf("unclosed '(' in %q", raw)
		}
		name, arg = strings.TrimSpace(rest[:i]), strings.TrimSpace(rest[i+1:len(rest)-1])
	}
	switch name {
	case "off", "":
		sp.kind = actOff
	case "pause":
		sp.kind = actPause
	case "sleep", "delay":
		sp.kind = actSleep
		d, err := time.ParseDuration(arg)
		if err != nil {
			if n, err2 := strconv.Atoi(arg); err2 == nil {
				d = time.Duration(n) * time.Millisecond
			} else {
				return sp, fmt.Errorf("bad sleep duration in %q", raw)
			}
		}
		sp.arg = d
	case "error", "return":
		sp.kind = actError
	case "crash", "exit":
		sp.kind = actCrash
	case "crash-once":
		sp.kind = actCrashOnce
	case "crash-lose-unflushed":
		sp.kind = actCrashLoseUnflushed
	default:
		return sp, fmt.Errorf("unknown failpoint action %q", name)
	}
	return sp, nil
}

type point struct {
	spec    spec
	release chan struct{} // closed when the spec is replaced or removed
	hits    uint64
	waiting int
}

// Registry holds the armed failpoints of one node. Production binaries use
// Default; in-process tests give each simulated node its own Registry.
type Registry struct {
	armed  atomic.Int32
	mu     sync.Mutex
	points map[string]*point

	// StateDir stores crash-once markers so they survive restarts.
	StateDir string
	// OnCrash, when set, replaces os.Exit for crash actions. Inject then
	// returns ErrCrashed. In-process tests use it to kill a simulated node.
	OnCrash func(name string)
	// Logger receives a record whenever a failpoint fires.
	Logger *slog.Logger
}

// New returns an empty registry.
func New() *Registry {
	return &Registry{points: make(map[string]*point)}
}

// Default is the process-wide registry used by the binaries.
var Default = New()

// exitFunc is swapped in tests.
var exitFunc = os.Exit

// Enable arms a failpoint with a spec. "off" is the same as Disable.
func (r *Registry) Enable(name, specStr string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("failpoint name is empty")
	}
	sp, err := parseSpec(specStr)
	if err != nil {
		return err
	}
	if sp.kind == actOff {
		r.Disable(name)
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.points[name]; ok {
		close(old.release)
	} else {
		r.armed.Add(1)
	}
	r.points[name] = &point{spec: sp, release: make(chan struct{})}
	return nil
}

// Disable disarms a failpoint and releases any goroutine paused on it.
func (r *Registry) Disable(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.points[name]; ok {
		close(p.release)
		delete(r.points, name)
		r.armed.Add(-1)
	}
}

// DisableAll disarms every failpoint.
func (r *Registry) DisableAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name, p := range r.points {
		close(p.release)
		delete(r.points, name)
		r.armed.Add(-1)
	}
}

// EnableList arms failpoints from "name=spec;name2=spec2".
func (r *Registry) EnableList(s string) error {
	var errs []error
	for _, item := range strings.FieldsFunc(s, func(c rune) bool { return c == ';' || c == '\n' }) {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		name, sp, ok := strings.Cut(item, "=")
		if !ok {
			errs = append(errs, fmt.Errorf("bad failpoint %q: want name=spec", item))
			continue
		}
		if err := r.Enable(name, sp); err != nil {
			errs = append(errs, fmt.Errorf("failpoint %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// Status describes one armed failpoint.
type Status struct {
	Spec    string `json:"spec"`
	Hits    uint64 `json:"hits"`
	Waiting int    `json:"waiting"`
}

// List returns the armed failpoints.
func (r *Registry) List() map[string]Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]Status, len(r.points))
	for name, p := range r.points {
		out[name] = Status{Spec: p.spec.raw, Hits: p.hits, Waiting: p.waiting}
	}
	return out
}

// Waiting reports how many goroutines are currently paused on name.
func (r *Registry) Waiting(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.points[name]; ok {
		return p.waiting
	}
	return 0
}

// Inject evaluates the failpoint name. It returns nil when the failpoint is not
// armed, ErrInjected for "error", and ErrCrashed for an in-process crash.
func (r *Registry) Inject(name string) error {
	return r.InjectCrash(name, nil)
}

// InjectCrash is like Inject, but for a "crash-lose-unflushed" action it
// first calls onLoseUnflushed synchronously, before the process actually
// exits (OnCrash or os.Exit), so the caller can drop any state it has not
// yet made durable. onLoseUnflushed is ignored for every other action, and
// may be nil.
func (r *Registry) InjectCrash(name string, onLoseUnflushed func()) error {
	if r == nil || r.armed.Load() == 0 {
		return nil
	}
	r.mu.Lock()
	p, ok := r.points[name]
	if !ok {
		r.mu.Unlock()
		return nil
	}
	if p.spec.count == 0 {
		r.mu.Unlock()
		return nil
	}
	if p.spec.count > 0 {
		p.spec.count--
	}
	p.hits++
	sp, release := p.spec, p.release
	if sp.kind == actPause {
		p.waiting++
	}
	r.mu.Unlock()

	if r.Logger != nil {
		r.Logger.Warn("failpoint triggered", "failpoint", name, "action", sp.raw)
	}
	switch sp.kind {
	case actPause:
		<-release
		r.mu.Lock()
		p.waiting--
		r.mu.Unlock()
		return nil
	case actSleep:
		select {
		case <-time.After(sp.arg):
		case <-release:
		}
		return nil
	case actError:
		return fmt.Errorf("%w (%s)", ErrInjected, name)
	case actCrash:
		return r.crash(name)
	case actCrashOnce:
		if r.StateDir != "" {
			marker := filepath.Join(r.StateDir, "failpoint-"+name+".fired")
			if _, err := os.Stat(marker); err == nil {
				return nil
			}
			_ = os.MkdirAll(r.StateDir, 0o755)
			if f, err := os.Create(marker); err == nil {
				_ = f.Sync()
				_ = f.Close()
			}
		} else {
			r.Disable(name)
		}
		return r.crash(name)
	case actCrashLoseUnflushed:
		if onLoseUnflushed != nil {
			onLoseUnflushed()
		}
		return r.crash(name)
	}
	return nil
}

func (r *Registry) crash(name string) error {
	if r.OnCrash != nil {
		r.OnCrash(name)
		return fmt.Errorf("%w (%s)", ErrCrashed, name)
	}
	fmt.Fprintf(os.Stderr, "failpoint %s: crashing process\n", name)
	exitFunc(137)
	return fmt.Errorf("%w (%s)", ErrCrashed, name) // unreachable outside tests
}

// Handler serves the failpoint admin API:
//
//	GET    /failpoints          list armed failpoints (JSON)
//	PUT    /failpoints/{name}   arm; request body is the spec, e.g. "crash"
//	POST   /failpoints/{name}   same as PUT
//	DELETE /failpoints/{name}   disarm
//	DELETE /failpoints          disarm all
func (r *Registry) Handler() http.Handler {
	mux := http.NewServeMux()
	list := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"armed": r.List(), "known": sortedKnown()})
	}
	set := func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(io.LimitReader(req.Body, 4096))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sp := strings.TrimSpace(string(body))
		if sp == "" {
			sp = req.URL.Query().Get("spec")
		}
		if err := r.Enable(req.PathValue("name"), sp); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
	mux.HandleFunc("GET /failpoints", list)
	mux.HandleFunc("PUT /failpoints/{name}", set)
	mux.HandleFunc("POST /failpoints/{name}", set)
	mux.HandleFunc("DELETE /failpoints/{name}", func(w http.ResponseWriter, req *http.Request) {
		r.Disable(req.PathValue("name"))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /failpoints", func(w http.ResponseWriter, _ *http.Request) {
		r.DisableAll()
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func sortedKnown() []string {
	k := KnownNames()
	sort.Strings(k)
	return k
}
