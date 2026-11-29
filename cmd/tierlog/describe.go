package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"
	"time"

	"tierlog/client"
	"tierlog/client/consumer"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
)

// runTopicDescribe prints, per partition: leader, leader epoch, partition
// epoch, replicas, ISR, high watermark, log end offset, log start offset,
// the local offset range, the remote (object storage) offset range and the
// number of remote segments.
func runTopicDescribe(args []string) error {
	fs := flag.NewFlagSet("topic describe", flag.ContinueOnError)
	boot := bootstrapFlag(fs)
	ctrls := controllersFlag(fs)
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
	// The remote segment count comes from the controller; describe still
	// works (with "-") if no controller is reachable.
	pool := client.NewPool()
	defer pool.Close()
	cc, _ := controllerClient(ctx, pool, *ctrls, *boot)

	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TOPIC\tPART\tLEADER\tEPOCH\tP-EPOCH\tREPLICAS\tISR\tHW\tLEO\tLOG-START\tLOCAL\tREMOTE\tREMOTE-SEGS")
	for _, t := range topics {
		for _, p := range meta.Partitions(t.Name) {
			hw, leo, start, local := "-", "-", "-", "-"
			lctx, lcancel := context.WithTimeout(ctx, 3*time.Second)
			resp, err := c.ListOffsets(lctx, consumer.TopicPartition{Topic: p.Topic, Partition: p.Partition}, pb.OffsetSpec_LATEST, 0)
			lcancel()
			if err == nil {
				hw = fmt.Sprint(resp.HighWatermark)
				leo = fmt.Sprint(resp.LogEndOffset)
				start = fmt.Sprint(resp.LogStartOffset)
				local = fmt.Sprintf("[%d..%d)", resp.LocalStartOffset, resp.LogEndOffset)
			} else {
				hw = "err:" + shortErr(err)
			}
			remote := "-"
			if p.RemoteEndOffset >= 0 && p.RemoteLogStartOffset >= 0 {
				remote = fmt.Sprintf("[%d..%d]", p.RemoteLogStartOffset, p.RemoteEndOffset)
			}
			segs := "-"
			if cc != nil {
				if n, ok := remoteSegmentCount(ctx, cc, p.Topic, p.Partition); ok {
					segs = fmt.Sprint(n)
				}
			}
			leader := fmt.Sprint(p.Leader)
			if p.Leader < 0 {
				leader = "none"
			}
			fmt.Fprintf(tw, "%s\t%d\t%s\t%d\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", p.Topic, p.Partition, leader,
				p.LeaderEpoch, p.PartitionEpoch, ids(p.Replicas), ids(p.Isr), hw, leo, start, local, remote, segs)
		}
	}
	return tw.Flush()
}

func remoteSegmentCount(ctx context.Context, cc *client.ControllerClient, topic string, part int32) (int, bool) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	n := 0
	err := cc.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.ListRemoteSegments(ctx, &pb.ListRemoteSegmentsRequest{Topic: topic, Partition: part})
		if err != nil {
			return nil, "", err
		}
		n = 0
		for _, s := range r.Segments {
			if s.State == pb.RemoteSegmentState_COMMITTED {
				n++
			}
		}
		return r.Error, r.LeaderHint, nil
	})
	return n, err == nil
}

// runCluster prints brokers (with their liveness as seen by the controller)
// and the controller quorum.
func runCluster(args []string) error {
	if len(args) == 0 || args[0] != "describe" {
		return fmt.Errorf("usage: tierlog cluster describe [--bootstrap addrs] [--controllers addrs]")
	}
	fs := flag.NewFlagSet("cluster describe", flag.ContinueOnError)
	boot := bootstrapFlag(fs)
	ctrls := controllersFlag(fs)
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	ctx, cancel := signalCtx()
	defer cancel()
	pool := client.NewPool()
	defer pool.Close()
	m := client.NewMetadata(pool, config.SplitList(*boot))
	if err := m.RefreshWithRetry(ctx, 3); err != nil {
		return err
	}
	fmt.Println("BROKERS")
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tSTATE\tADDRESS\tEXTERNAL\tADMIN")
	for _, b := range m.Brokers() {
		state := "alive"
		if b.Fenced {
			state = "fenced"
		}
		ext := b.ExternalAddr
		if ext == "" {
			ext = "-"
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\n", b.Id, state, b.Addr, ext, b.AdminAddr)
	}
	_ = tw.Flush()
	fmt.Println("\nCONTROLLERS")
	cargs := []string{"status", "--bootstrap", *boot}
	if *ctrls != "" {
		cargs = append(cargs, "--controllers", *ctrls)
	}
	return runController(cargs)
}
