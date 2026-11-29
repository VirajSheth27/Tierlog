// Package config parses broker and controller settings from command-line flags
// and environment variables.
//
// Every flag "--foo-bar" can also be set with the environment variable
// TIERLOG_FOO_BAR. Precedence: flag > environment variable > built-in default.
package config

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// EnvName returns the environment variable that backs a flag name.
func EnvName(flagName string) string {
	return "TIERLOG_" + strings.ToUpper(strings.ReplaceAll(flagName, "-", "_"))
}

// binder registers flags whose defaults come from the environment. Parse errors
// in environment values are collected and reported by Err.
type binder struct {
	fs   *flag.FlagSet
	errs []error
}

func newBinder(name string) *binder {
	return &binder{fs: flag.NewFlagSet(name, flag.ContinueOnError)}
}

func (b *binder) env(name string) (string, bool) {
	v, ok := os.LookupEnv(EnvName(name))
	if !ok || strings.TrimSpace(v) == "" {
		return "", false
	}
	return strings.TrimSpace(v), true
}

func (b *binder) bad(name, v string, err error) {
	b.errs = append(b.errs, fmt.Errorf("%s=%q: %w", EnvName(name), v, err))
}

func (b *binder) usage(name, usage string) string {
	return fmt.Sprintf("%s (env %s)", usage, EnvName(name))
}

func (b *binder) String(p *string, name, def, usage string) {
	if v, ok := b.env(name); ok {
		def = v
	}
	b.fs.StringVar(p, name, def, b.usage(name, usage))
}

func (b *binder) Int(p *int, name string, def int, usage string) {
	if v, ok := b.env(name); ok {
		if n, err := strconv.Atoi(v); err != nil {
			b.bad(name, v, err)
		} else {
			def = n
		}
	}
	b.fs.IntVar(p, name, def, b.usage(name, usage))
}

func (b *binder) Int64(p *int64, name string, def int64, usage string) {
	if v, ok := b.env(name); ok {
		if n, err := strconv.ParseInt(v, 10, 64); err != nil {
			b.bad(name, v, err)
		} else {
			def = n
		}
	}
	b.fs.Int64Var(p, name, def, b.usage(name, usage))
}

func (b *binder) Bool(p *bool, name string, def bool, usage string) {
	if v, ok := b.env(name); ok {
		if n, err := strconv.ParseBool(v); err != nil {
			b.bad(name, v, err)
		} else {
			def = n
		}
	}
	b.fs.BoolVar(p, name, def, b.usage(name, usage))
}

// Duration accepts Go durations ("6s", "500ms"); a bare integer is read as
// milliseconds so that values like TIERLOG_LOCAL_RETENTION=60000 also work.
func (b *binder) Duration(p *time.Duration, name string, def time.Duration, usage string) {
	if v, ok := b.env(name); ok {
		if d, err := ParseDuration(v); err != nil {
			b.bad(name, v, err)
		} else {
			def = d
		}
	}
	*p = def
	b.fs.Func(name, b.usage(name, usage)+fmt.Sprintf(" (default %s)", def), func(s string) error {
		d, err := ParseDuration(s)
		if err != nil {
			return err
		}
		*p = d
		return nil
	})
}

// List is a comma-separated list of strings.
func (b *binder) List(p *[]string, name, def, usage string) {
	if v, ok := b.env(name); ok {
		def = v
	}
	*p = SplitList(def)
	b.fs.Func(name, b.usage(name, usage)+fmt.Sprintf(" (default %q)", def), func(s string) error {
		*p = SplitList(s)
		return nil
	})
}

func (b *binder) parse(args []string) error {
	if err := b.fs.Parse(args); err != nil {
		return err
	}
	return errors.Join(b.errs...)
}

// ParseDuration parses a Go duration or a bare number of milliseconds.
func ParseDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Duration(n) * time.Millisecond, nil
	}
	return time.ParseDuration(s)
}

// SplitList splits a comma-separated list, dropping empty items.
func SplitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// Common holds settings shared by brokers and controllers.
type Common struct {
	LogLevel          string
	AdminAddr         string // HTTP: /metrics, /healthz, /failpoints
	Failpoints        string // e.g. "tiered.before-commit=crash;tiered.before-local-delete=pause"
	SessionTimeout    time.Duration
	HeartbeatInterval time.Duration
}

func (c *Common) bind(b *binder, defaultAdmin string) {
	b.String(&c.LogLevel, "log-level", "info", "log level: debug, info, warn, error")
	b.String(&c.AdminAddr, "admin-addr", defaultAdmin, "HTTP listen address for /metrics, /healthz and /failpoints")
	b.String(&c.Failpoints, "failpoints", "", "failpoints to arm at start, e.g. name=crash;other=pause")
	b.Duration(&c.SessionTimeout, "session-timeout", 6*time.Second, "broker is declared dead after this long without a heartbeat")
	b.Duration(&c.HeartbeatInterval, "heartbeat-interval", time.Second, "interval between broker heartbeats to the controller")
}

func (c *Common) validate() error {
	var errs []error
	if c.HeartbeatInterval <= 0 {
		errs = append(errs, errors.New("heartbeat-interval must be > 0"))
	}
	if c.SessionTimeout <= c.HeartbeatInterval {
		errs = append(errs, errors.New("session-timeout must be greater than heartbeat-interval"))
	}
	return errors.Join(errs...)
}

// S3 holds object storage settings (MinIO or any S3-compatible service).
type S3 struct {
	Enabled   bool
	Endpoint  string
	Bucket    string
	AccessKey string
	SecretKey string
	UseSSL    bool
	Region    string
}

func (s *S3) bind(b *binder) {
	b.Bool(&s.Enabled, "tiering", true, "enable tiered storage in S3-compatible object storage")
	b.String(&s.Endpoint, "s3-endpoint", "localhost:9000", "S3-compatible endpoint host:port")
	b.String(&s.Bucket, "s3-bucket", "tierlog", "bucket for tiered segments")
	b.String(&s.AccessKey, "s3-access-key", "minioadmin", "S3 access key")
	b.String(&s.SecretKey, "s3-secret-key", "minioadmin", "S3 secret key")
	b.Bool(&s.UseSSL, "s3-use-ssl", false, "use HTTPS for S3")
	b.String(&s.Region, "s3-region", "us-east-1", "S3 region")
}

// Broker is the full broker configuration.
type Broker struct {
	Common
	S3 S3

	ID                  int
	ListenAddr          string
	AdvertisedAddr      string
	AdvertisedAdmin     string
	ExternalAddr        string
	ExternalControllers []string
	DataDir             string
	ControllerAddrs     []string

	ReplicaLagTimeMax  time.Duration
	SegmentBytes       int64
	SegmentMaxAge      time.Duration
	IndexIntervalBytes int
	FlushInterval      time.Duration
	FlushEveryWrite    bool
	LocalRetention     time.Duration
	TierCheckInterval  time.Duration
	RemoteCacheBytes   int64
	RemoteChunkBytes   int
	DefaultMinISR      int

	// Standalone runs a single broker without a controller: it leads every
	// partition of StandaloneTopics ("name:partitions,...") with epoch 0.
	Standalone       bool
	StandaloneTopics []string
}

// ParseBroker parses broker flags (args excludes the program name).
func ParseBroker(args []string) (*Broker, error) {
	c := &Broker{}
	b := newBinder("tierlog-broker")
	c.Common.bind(b, ":9100")
	c.S3.bind(b)
	b.Int(&c.ID, "id", -1, "unique broker id (required, >= 0)")
	b.String(&c.ListenAddr, "listen-addr", ":9092", "gRPC listen address")
	b.String(&c.AdvertisedAddr, "advertised-addr", "", "gRPC address other nodes use to reach this broker (default: listen-addr)")
	b.String(&c.AdvertisedAdmin, "advertised-admin-addr", "", "admin address advertised to the cluster (default: admin-addr)")
	b.String(&c.ExternalAddr, "external-addr", "", "address clients outside the cluster network use to reach this broker (optional)")
	b.List(&c.ExternalControllers, "external-controllers", "", "controller addresses for clients outside the cluster network (optional)")
	b.String(&c.DataDir, "data-dir", "data/broker", "directory for partition logs")
	b.List(&c.ControllerAddrs, "controllers", "localhost:9093", "comma-separated controller gRPC addresses")
	b.Duration(&c.ReplicaLagTimeMax, "replica-lag-time-max", 10*time.Second, "follower is removed from the ISR after lagging this long")
	b.Int64(&c.SegmentBytes, "segment-bytes", 1<<20, "roll a new segment after this many bytes")
	b.Duration(&c.SegmentMaxAge, "segment-max-age", 10*time.Minute, "roll a non-empty segment after this age")
	b.Int(&c.IndexIntervalBytes, "index-interval-bytes", 4096, "bytes of log between sparse index entries")
	b.Duration(&c.FlushInterval, "flush-interval", time.Second, "fsync the active segment this often")
	b.Bool(&c.FlushEveryWrite, "flush-every-write", false, "fsync after every append (slow; for experiments)")
	b.Duration(&c.LocalRetention, "local-retention", 60*time.Second, "keep tiered segments on local disk at least this long")
	b.Duration(&c.TierCheckInterval, "tier-check-interval", 2*time.Second, "how often to look for segments to upload or delete")
	b.Int64(&c.RemoteCacheBytes, "remote-cache-bytes", 256<<20, "size cap for the local cache of remote chunks")
	b.Int(&c.RemoteChunkBytes, "remote-chunk-bytes", 1<<20, "size of chunks fetched from object storage")
	b.Int(&c.DefaultMinISR, "default-min-isr", 2, "min.insync.replicas for topics that do not set it")
	b.Bool(&c.Standalone, "standalone", false, "run without a controller (single-broker development mode)")
	b.List(&c.StandaloneTopics, "standalone-topics", "", "topics for standalone mode as name:partitions, comma-separated")
	if err := b.parse(args); err != nil {
		return nil, err
	}
	if c.AdvertisedAddr == "" {
		c.AdvertisedAddr = c.ListenAddr
	}
	if c.AdvertisedAdmin == "" {
		c.AdvertisedAdmin = c.AdminAddr
	}
	return c, c.Validate()
}

// Validate checks broker settings for consistency.
func (c *Broker) Validate() error {
	errs := []error{c.Common.validate()}
	if c.ID < 0 {
		errs = append(errs, errors.New("id is required and must be >= 0"))
	}
	if len(c.ControllerAddrs) == 0 && !c.Standalone {
		errs = append(errs, errors.New("at least one controller address is required"))
	}
	if c.Standalone {
		if _, err := ParseTopicSpecs(c.StandaloneTopics); err != nil {
			errs = append(errs, err)
		}
	}
	if c.SegmentBytes < 1024 {
		errs = append(errs, errors.New("segment-bytes must be >= 1024"))
	}
	if c.ReplicaLagTimeMax <= 0 {
		errs = append(errs, errors.New("replica-lag-time-max must be > 0"))
	}
	if c.LocalRetention < 0 {
		errs = append(errs, errors.New("local-retention must be >= 0"))
	}
	if c.IndexIntervalBytes <= 0 {
		errs = append(errs, errors.New("index-interval-bytes must be > 0"))
	}
	return errors.Join(errs...)
}

// TopicSpec is a topic name and partition count.
type TopicSpec struct {
	Name       string
	Partitions int32
}

// ValidTopicName reports whether name is a legal topic name:
// 1-200 characters from [a-zA-Z0-9._-].
func ValidTopicName(name string) bool {
	if name == "" || len(name) > 200 || name == "." || name == ".." {
		return false
	}
	for _, c := range name {
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

// ParseTopicSpecs parses "name:partitions" items.
func ParseTopicSpecs(items []string) ([]TopicSpec, error) {
	var out []TopicSpec
	for _, it := range items {
		name, n, ok := strings.Cut(it, ":")
		if !ok {
			n = "1"
		}
		p, err := strconv.Atoi(n)
		if err != nil || p <= 0 || !ValidTopicName(name) {
			return nil, fmt.Errorf("bad topic spec %q: want name:partitions", it)
		}
		out = append(out, TopicSpec{Name: name, Partitions: int32(p)})
	}
	return out, nil
}

// Controller is the full controller configuration.
type Controller struct {
	Common
	S3 S3

	NodeID         string
	ListenAddr     string // gRPC
	AdvertisedAddr string
	RaftAddr       string // Raft TCP transport bind address
	RaftAdvertise  string
	DataDir        string
	// Peers is the static bootstrap membership: "id=raftAddr=grpcAddr,...".
	Peers     []string
	Bootstrap bool

	RaftHeartbeatTimeout  time.Duration
	RaftElectionTimeout   time.Duration
	RaftSnapshotThreshold uint64
	RaftSnapshotInterval  time.Duration

	OrphanGrace         time.Duration
	OrphanScanInterval  time.Duration
	RetentionInterval   time.Duration
	GroupSessionTimeout time.Duration
}

// ParseController parses controller flags (args excludes the program name).
func ParseController(args []string) (*Controller, error) {
	c := &Controller{}
	b := newBinder("tierlog-controller")
	c.Common.bind(b, ":9200")
	c.S3.bind(b)
	b.String(&c.NodeID, "node-id", "", "unique controller node id (required)")
	b.String(&c.ListenAddr, "listen-addr", ":9093", "gRPC listen address")
	b.String(&c.AdvertisedAddr, "advertised-addr", "", "gRPC address advertised to brokers (default: listen-addr)")
	b.String(&c.RaftAddr, "raft-addr", ":9094", "Raft transport bind address")
	b.String(&c.RaftAdvertise, "raft-advertised-addr", "", "Raft address advertised to peers (default: raft-addr)")
	b.String(&c.DataDir, "data-dir", "data/controller", "directory for Raft log and snapshots")
	b.List(&c.Peers, "peers", "", "bootstrap peers as id=raftAddr=grpcAddr, comma-separated (including this node)")
	b.Bool(&c.Bootstrap, "bootstrap", true, "bootstrap the Raft cluster from --peers if no state exists")
	b.Duration(&c.RaftHeartbeatTimeout, "raft-heartbeat-timeout", time.Second, "Raft heartbeat timeout (follower starts an election after this without a leader)")
	b.Duration(&c.RaftElectionTimeout, "raft-election-timeout", time.Second, "Raft election timeout")
	b.Duration(&c.RaftSnapshotInterval, "raft-snapshot-interval", 2*time.Minute, "how often Raft checks whether to take a snapshot")
	var snapThreshold int64
	b.Int64(&snapThreshold, "raft-snapshot-threshold", 1024, "Raft log entries between snapshots")
	b.Duration(&c.OrphanGrace, "orphan-grace", time.Hour, "delete unreferenced remote objects older than this")
	b.Duration(&c.OrphanScanInterval, "orphan-scan-interval", 5*time.Minute, "how often to scan object storage for orphans")
	b.Duration(&c.RetentionInterval, "retention-interval", 30*time.Second, "how often to enforce remote retention")
	b.Duration(&c.GroupSessionTimeout, "group-session-timeout", 10*time.Second, "default consumer group member session timeout")
	if err := b.parse(args); err != nil {
		return nil, err
	}
	if c.AdvertisedAddr == "" {
		c.AdvertisedAddr = c.ListenAddr
	}
	if c.RaftAdvertise == "" {
		c.RaftAdvertise = c.RaftAddr
	}
	if snapThreshold > 0 {
		c.RaftSnapshotThreshold = uint64(snapThreshold)
	}
	return c, c.Validate()
}

// Peer is one entry of the static controller membership.
type Peer struct {
	ID       string
	RaftAddr string
	GRPCAddr string
}

// ParsePeers parses "id=raftAddr=grpcAddr" entries.
func ParsePeers(items []string) ([]Peer, error) {
	var out []Peer
	for _, it := range items {
		parts := strings.Split(it, "=")
		if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
			return nil, fmt.Errorf("bad peer %q: want id=raftAddr=grpcAddr", it)
		}
		out = append(out, Peer{ID: parts[0], RaftAddr: parts[1], GRPCAddr: parts[2]})
	}
	return out, nil
}

// Validate checks controller settings for consistency.
func (c *Controller) Validate() error {
	errs := []error{c.Common.validate()}
	if c.NodeID == "" {
		errs = append(errs, errors.New("node-id is required"))
	}
	if _, err := ParsePeers(c.Peers); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
