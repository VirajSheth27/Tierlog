package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"text/tabwriter"
	"time"

	"tierlog/client"
	"tierlog/client/consumer"
	"tierlog/client/producer"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
)

func bootstrapFlag(fs *flag.FlagSet) *string {
	def := os.Getenv("TIERLOG_BOOTSTRAP")
	if def == "" {
		def = "localhost:9092"
	}
	return fs.String("bootstrap", def, "comma-separated broker addresses (env TIERLOG_BOOTSTRAP)")
}

func signalCtx() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt)
}

// ---- topic -------------------------------------------------------------

func runTopic(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: tierlog topic describe <name> [--bootstrap addrs]")
	}
	switch args[0] {
	case "describe":
		return runTopicDescribe(args[1:])
	case "create":
		return runTopicCreate(args[1:])
	case "list":
		return runTopicDescribe(args[1:])
	default:
		return fmt.Errorf("unknown topic subcommand %q (want create, describe or list)", args[0])
	}
}

func controllersFlag(fs *flag.FlagSet) *string {
	return fs.String("controllers", os.Getenv("TIERLOG_CONTROLLERS"),
		"comma-separated controller addresses (env TIERLOG_CONTROLLERS; default: ask the bootstrap broker)")
}

// controllerClient builds a controller client from --controllers, or from the
// controller addresses a bootstrap broker reports.
func controllerClient(ctx context.Context, pool *client.Pool, controllers, bootstrap string) (*client.ControllerClient, error) {
	addrs := config.SplitList(controllers)
	if len(addrs) == 0 {
		// Ask a broker; it reports external controller addresses when this
		// CLI runs outside the cluster network (e.g. on the Docker host).
		m := client.NewMetadata(pool, config.SplitList(bootstrap))
		if err := m.Refresh(ctx); err == nil {
			addrs = m.ControllerAddrs()
		}
	}
	if len(addrs) == 0 {
		return nil, errors.New("no controller addresses: pass --controllers or set TIERLOG_CONTROLLERS")
	}
	return client.NewControllerClient(pool, addrs), nil
}

func runTopicCreate(args []string) error {
	fs := flag.NewFlagSet("topic create", flag.ContinueOnError)
	boot := bootstrapFlag(fs)
	ctrls := controllersFlag(fs)
	name := fs.String("name", "", "topic name (required)")
	partitions := fs.Int("partitions", 1, "number of partitions")
	rf := fs.Int("rf", 3, "replication factor")
	minISR := fs.Int("min-isr", 0, "min in-sync replicas for acks=all (default 2 if rf >= 2, else 1)")
	retention := fs.Duration("retention", 0, "total retention including object storage (0 = forever)")
	retentionBytes := fs.Int64("retention-bytes", 0, "total retention by size (0 = unlimited)")
	pos, rest := splitName(args)
	if err := fs.Parse(rest); err != nil {
		return err
	}
	if *name == "" {
		*name = pos
	}
	if *name == "" {
		return errors.New("--name is required")
	}
	ctx, cancel := signalCtx()
	defer cancel()
	pool := client.NewPool()
	defer pool.Close()
	cc, err := controllerClient(ctx, pool, *ctrls, *boot)
	if err != nil {
		return err
	}
	var resp *pb.CreateTopicResponse
	err = cc.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.CreateTopic(ctx, &pb.CreateTopicRequest{Name: *name, NumPartitions: int32(*partitions),
			ReplicationFactor: int32(*rf), Config: &pb.TopicConfig{MinInsyncReplicas: int32(*minISR),
				RetentionMs: retention.Milliseconds(), RetentionBytes: *retentionBytes}})
		if err != nil {
			return nil, "", err
		}
		resp = r
		return r.Error, r.LeaderHint, nil
	})
	if err != nil {
		return err
	}
	fmt.Printf("created topic %s\n", *name)
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "PART\tLEADER\tREPLICAS")
	for _, p := range resp.Partitions {
		fmt.Fprintf(tw, "%d\t%d\t%s\n", p.Partition, p.Leader, ids(p.Replicas))
	}
	return tw.Flush()
}

// ---- controller --------------------------------------------------------

func runController(args []string) error {
	if len(args) == 0 || args[0] != "status" {
		return errors.New("usage: tierlog controller status [--controllers addrs]")
	}
	fs := flag.NewFlagSet("controller status", flag.ContinueOnError)
	boot := bootstrapFlag(fs)
	ctrls := controllersFlag(fs)
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	ctx, cancel := signalCtx()
	defer cancel()
	pool := client.NewPool()
	defer pool.Close()
	cc, err := controllerClient(ctx, pool, *ctrls, *boot)
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ADDRESS\tNODE\tSTATE\tTERM\tCOMMIT\tMETADATA_VERSION\tLEADER")
	for _, addr := range cc.Addrs() {
		conn, err := pool.Get(addr)
		if err != nil {
			fmt.Fprintf(tw, "%s\t-\tunreachable\t\t\t\t\n", addr)
			continue
		}
		cctx, c2 := context.WithTimeout(ctx, 3*time.Second)
		st, err := pb.NewControllerServiceClient(conn).ControllerStatus(cctx, &pb.ControllerStatusRequest{})
		c2()
		if err != nil {
			fmt.Fprintf(tw, "%s\t-\tunreachable\t\t\t\t\n", addr)
			continue
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%d\t%s\n", addr, st.NodeId, st.RaftState, st.Term, st.CommitIndex, st.MetadataVersion, st.LeaderAddr)
	}
	return tw.Flush()
}

func runTopicDescribe(args []string) error {
	fs := flag.NewFlagSet("topic describe", flag.ContinueOnError)
	boot := bootstrapFlag(fs)
	name, rest := splitName(args)
	if err := fs.Parse(rest); err != nil {
		return err
	}
	if name == "" && fs.NArg() > 0 {
		name = fs.Arg(0)
	}
	ctx, cancel := signalCtx()
	defer cancel()
	c, err := consumer.New(ctx, consumer.Config{Bootstrap: config.SplitList(*boot)})
	if err != nil {
		return err
	}
	defer c.Close()
	meta := c.Metadata()
	topics := meta.Topics()
	if name != "" {
		if _, err := meta.EnsureTopic(ctx, name); err != nil {
			return err
		}
		topics = nil
		for _, t := range meta.Topics() {
			if t.Name == name {
				topics = append(topics, t)
			}
		}
	}
	if len(topics) == 0 {
		fmt.Println("no topics")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TOPIC\tPART\tLEADER\tEPOCH\tREPLICAS\tISR\tHW\tLEO\tLOCAL\tREMOTE")
	for _, t := range topics {
		for _, p := range meta.Partitions(t.Name) {
			hw, leo, local := "-", "-", "-"
			resp, err := c.ListOffsets(ctx, consumer.TopicPartition{Topic: p.Topic, Partition: p.Partition}, pb.OffsetSpec_LATEST, 0)
			if err == nil {
				hw = fmt.Sprint(resp.HighWatermark)
				leo = fmt.Sprint(resp.LogEndOffset)
				local = fmt.Sprintf("[%d..%d)", resp.LocalStartOffset, resp.LogEndOffset)
			} else {
				hw = "err:" + shortErr(err)
			}
			remote := "-"
			if p.RemoteEndOffset >= 0 && p.RemoteLogStartOffset >= 0 {
				remote = fmt.Sprintf("[%d..%d]", p.RemoteLogStartOffset, p.RemoteEndOffset)
			}
			leader := fmt.Sprint(p.Leader)
			if p.Leader < 0 {
				leader = "none"
			}
			fmt.Fprintf(tw, "%s\t%d\t%s\t%d\t%s\t%s\t%s\t%s\t%s\t%s\n", p.Topic, p.Partition, leader, p.LeaderEpoch,
				ids(p.Replicas), ids(p.Isr), hw, leo, local, remote)
		}
	}
	return tw.Flush()
}

func shortErr(err error) string {
	if c := client.CodeOf(err); c != pb.ErrorCode_NONE {
		return c.String()
	}
	return "unreachable"
}

func ids(v []int32) string {
	parts := make([]string, len(v))
	for i, x := range v {
		parts[i] = fmt.Sprint(x)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

// splitName lets a positional name appear before or after flags.
func splitName(args []string) (string, []string) {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		return args[0], args[1:]
	}
	return "", args
}

// ---- produce -----------------------------------------------------------

func runProduce(args []string) error {
	fs := flag.NewFlagSet("produce", flag.ContinueOnError)
	boot := bootstrapFlag(fs)
	topic := fs.String("topic", "", "topic to write to (required)")
	partition := fs.Int("partition", -1, "partition (-1 = choose by key / round-robin)")
	acks := fs.String("acks", "all", "acks: all or 1")
	key := fs.String("key", "", "record key (empty = no key)")
	count := fs.Int("count", 0, "send this many generated records instead of reading stdin")
	size := fs.Int("size", 100, "value size in bytes for generated records")
	batch := fs.Int("batch", 100, "records per request")
	quiet := fs.Bool("quiet", false, "do not print per-record offsets")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *topic == "" {
		return errors.New("--topic is required")
	}
	a := producer.AcksAll
	switch *acks {
	case "all", "-1":
	case "1":
		a = producer.AcksLeader
	default:
		return fmt.Errorf("--acks must be all or 1")
	}
	ctx, cancel := signalCtx()
	defer cancel()
	p, err := producer.New(ctx, producer.Config{Bootstrap: config.SplitList(*boot), Acks: a})
	if err != nil {
		return err
	}
	defer p.Close()

	var k []byte
	if *key != "" {
		k = []byte(*key)
	}
	var pending []producer.Record
	sent := 0
	start := time.Now()
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		md, err := p.SendBatch(ctx, pending)
		if err != nil {
			return err
		}
		sent += len(md)
		if !*quiet {
			for _, m := range md {
				fmt.Printf("%s-%d@%d\n", m.Topic, m.Partition, m.Offset)
			}
		}
		pending = pending[:0]
		return nil
	}
	add := func(v []byte) error {
		pending = append(pending, producer.Record{Topic: *topic, Partition: int32(*partition), Key: k, Value: v})
		if len(pending) >= *batch {
			return flush()
		}
		return nil
	}
	if *count > 0 {
		for i := 0; i < *count; i++ {
			v := make([]byte, *size)
			for j := range v {
				v[j] = 'a' + byte((i+j)%26) // printable filler
			}
			copy(v, fmt.Sprintf("record-%d ", i))
			if err := add(v); err != nil {
				return err
			}
		}
	} else {
		sc := bufio.NewScanner(os.Stdin)
		sc.Buffer(make([]byte, 1<<20), 8<<20)
		for sc.Scan() {
			if err := add(append([]byte(nil), sc.Bytes()...)); err != nil {
				return err
			}
		}
		if err := sc.Err(); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
	}
	if err := flush(); err != nil {
		return err
	}
	el := time.Since(start)
	fmt.Fprintf(os.Stderr, "sent %d records in %s (%.0f rec/s)\n", sent, el.Round(time.Millisecond), float64(sent)/el.Seconds())
	return nil
}

// ---- consume -----------------------------------------------------------

func runConsume(args []string) error {
	fs := flag.NewFlagSet("consume", flag.ContinueOnError)
	boot := bootstrapFlag(fs)
	topic := fs.String("topic", "", "topic to read (required)")
	partition := fs.Int("partition", -1, "partition (-1 = all partitions)")
	offset := fs.Int64("offset", -1, "start offset (-1 = use --from-beginning or the end)")
	fromBeginning := fs.Bool("from-beginning", false, "start at the earliest offset (including tiered data)")
	maxRecords := fs.Int("max", 0, "stop after this many records (0 = unlimited)")
	follow := fs.Bool("follow", false, "keep waiting for new records instead of exiting when caught up")
	showKey := fs.Bool("print-key", false, "print keys")
	showMeta := fs.Bool("print-offset", true, "print partition and offset")
	group := fs.String("group", "", "consume as a member of this consumer group (committed offsets, partition assignment)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *topic == "" {
		return errors.New("--topic is required")
	}
	ctx, cancel := signalCtx()
	defer cancel()
	reset := consumer.ResetLatest
	if *fromBeginning {
		reset = consumer.ResetEarliest
	}
	cfg := consumer.Config{Bootstrap: config.SplitList(*boot), AutoOffsetReset: reset}
	if *group != "" {
		cfg.Group, cfg.Topics = *group, []string{*topic}
		if *partition >= 0 || *offset >= 0 {
			return errors.New("--group cannot be combined with --partition or --offset")
		}
	}
	c, err := consumer.New(ctx, cfg)
	if err != nil {
		return err
	}
	defer c.Close() // commits positions and leaves the group
	var tps []consumer.TopicPartition
	if *group == "" {
		tps, err = c.PartitionsFor(ctx, *topic)
		if err != nil {
			return err
		}
		if *partition >= 0 {
			if *partition >= len(tps) {
				return fmt.Errorf("topic %s has %d partitions", *topic, len(tps))
			}
			tps = []consumer.TopicPartition{tps[*partition]}
		}
		c.Assign(tps...)
		if *offset >= 0 {
			for _, tp := range tps {
				c.Seek(tp, *offset)
			}
		}
	}
	n := 0
	for {
		recs, err := c.Poll(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		for _, r := range recs {
			var b strings.Builder
			if *showMeta {
				fmt.Fprintf(&b, "%s-%d@%d\t", r.Topic, r.Partition, r.Offset)
			}
			if *showKey {
				fmt.Fprintf(&b, "%s\t", r.Key)
			}
			b.Write(r.Value)
			fmt.Println(b.String())
			n++
			if *maxRecords > 0 && n >= *maxRecords {
				return nil
			}
		}
		if *group != "" {
			tps = c.Assignment()
		}
		if len(recs) == 0 && !*follow && len(tps) > 0 && caughtUp(c, tps) {
			fmt.Fprintf(os.Stderr, "consumed %d records\n", n)
			return nil
		}
	}
}

func caughtUp(c *consumer.Consumer, tps []consumer.TopicPartition) bool {
	for _, tp := range tps {
		pos, ok := c.Position(tp)
		hw := c.HighWatermark(tp)
		if !ok || hw < 0 || pos < hw {
			return false
		}
	}
	return true
}
