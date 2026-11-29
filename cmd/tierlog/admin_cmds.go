package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
)

// ---- group -------------------------------------------------------------

func runGroup(args []string) error {
	if len(args) == 0 || args[0] != "describe" {
		return errors.New("usage: tierlog group describe <group> [--controllers addrs]")
	}
	fs := flag.NewFlagSet("group describe", flag.ContinueOnError)
	boot := bootstrapFlag(fs)
	ctrls := controllersFlag(fs)
	name, rest := splitName(args[1:])
	if err := fs.Parse(rest); err != nil {
		return err
	}
	if name == "" && fs.NArg() > 0 {
		name = fs.Arg(0)
	}
	if name == "" {
		return errors.New("group name is required")
	}
	ctx, cancel := signalCtx()
	defer cancel()
	pool := client.NewPool()
	defer pool.Close()
	cc, err := controllerClient(ctx, pool, *ctrls, *boot)
	if err != nil {
		return err
	}
	var resp *pb.DescribeGroupResponse
	err = cc.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.DescribeGroup(ctx, &pb.DescribeGroupRequest{Group: name})
		if err != nil {
			return nil, "", err
		}
		resp = r
		return r.Error, r.LeaderHint, nil
	})
	if err != nil {
		return err
	}
	fmt.Printf("group %s  generation %d  members %d\n\n", name, resp.Generation, len(resp.Members))
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "MEMBER\tASSIGNMENT")
	for _, m := range resp.Members {
		var parts []string
		for _, a := range m.Assignment {
			parts = append(parts, fmt.Sprintf("%s%v", a.Topic, a.Partitions))
		}
		fmt.Fprintf(tw, "%s\t%s\n", m.MemberId, strings.Join(parts, " "))
	}
	_ = tw.Flush()
	fmt.Println()
	tw = tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TOPIC\tPARTITION\tCOMMITTED")
	for _, o := range resp.Committed {
		fmt.Fprintf(tw, "%s\t%d\t%d\n", o.Topic, o.Partition, o.Offset)
	}
	return tw.Flush()
}

// ---- failpoint ---------------------------------------------------------

const failpointUsage = `usage:
  tierlog failpoint list  (--admin host:port | --broker id)
  tierlog failpoint set   (--admin host:port | --broker id) name=spec
  tierlog failpoint clear (--admin host:port | --broker id) [name]

spec: off | pause | sleep(500ms) | error | crash | crash-once, optionally N*spec`

func runFailpoint(args []string) error {
	if len(args) == 0 {
		return errors.New(failpointUsage)
	}
	sub := args[0]
	fs := flag.NewFlagSet("failpoint", flag.ContinueOnError)
	boot := bootstrapFlag(fs)
	adminAddr := fs.String("admin", "", "admin HTTP address of the node (e.g. localhost:19100)")
	brokerID := fs.Int("broker", -1, "broker id (its admin address is taken from cluster metadata)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	ctx, cancel := signalCtx()
	defer cancel()
	addr := *adminAddr
	if addr == "" {
		if *brokerID < 0 {
			return errors.New("pass --admin or --broker\n" + failpointUsage)
		}
		pool := client.NewPool()
		defer pool.Close()
		m := client.NewMetadata(pool, config.SplitList(*boot))
		if err := m.Refresh(ctx); err != nil {
			return err
		}
		for _, b := range m.Brokers() {
			if b.Id == int32(*brokerID) {
				addr = b.AdminAddr
			}
		}
		if addr == "" {
			return fmt.Errorf("broker %d not found or has no admin address", *brokerID)
		}
	}
	base := "http://" + addr + "/failpoints"
	switch sub {
	case "list":
		return httpDo(ctx, http.MethodGet, base, "")
	case "set":
		if fs.NArg() != 1 || !strings.Contains(fs.Arg(0), "=") {
			return errors.New(failpointUsage)
		}
		name, spec, _ := strings.Cut(fs.Arg(0), "=")
		if err := httpDo(ctx, http.MethodPut, base+"/"+name, spec); err != nil {
			return err
		}
		fmt.Printf("armed %s=%s on %s\n", name, spec, addr)
		return nil
	case "clear":
		url := base
		if fs.NArg() == 1 {
			url += "/" + fs.Arg(0)
		}
		if err := httpDo(ctx, http.MethodDelete, url, ""); err != nil {
			return err
		}
		fmt.Printf("cleared on %s\n", addr)
		return nil
	default:
		return errors.New(failpointUsage)
	}
}

func httpDo(ctx context.Context, method, url, body string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: %s %s", method, url, strconv.Itoa(resp.StatusCode), strings.TrimSpace(string(out)))
	}
	if len(out) > 0 {
		fmt.Println(strings.TrimSpace(string(out)))
	}
	return nil
}
