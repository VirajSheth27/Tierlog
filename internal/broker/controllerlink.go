package broker

import (
	"context"
	"time"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/failpoint"
)

// controllerLoop registers this broker with the controller, sends heartbeats
// every HeartbeatInterval and pulls new metadata whenever the controller's
// metadata version moves past what this broker has applied.
func (b *Broker) controllerLoop() {
	defer b.wg.Done()
	registered := false
	interval := b.cfg.HeartbeatInterval
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-b.stopCh:
			return
		case <-timer.C:
		}
		timer.Reset(interval)
		ctx, cancel := context.WithTimeout(context.Background(), b.cfg.SessionTimeout)
		if !registered {
			if err := b.register(ctx); err != nil {
				b.log.Warn("controller registration failed", "err", err)
				cancel()
				continue
			}
			registered = true
			b.log.Info("registered with controller", "incarnation", b.self.Incarnation)
		}
		version, fenced, err := b.heartbeat(ctx)
		switch {
		case err != nil:
			b.log.Warn("controller heartbeat failed", "err", err)
		case fenced:
			b.log.Warn("controller says this broker is fenced; re-registering")
			registered = false
			timer.Reset(0)
		case version > b.meta.Load().Version:
			if err := b.refreshMetadata(ctx); err != nil {
				b.log.Warn("metadata refresh failed", "err", err)
			}
		}
		cancel()
	}
}

// controllerCall wraps every controller RPC so the "drop controller RPC"
// failpoint can simulate this broker being cut off from the controller.
func (b *Broker) controllerCall(ctx context.Context, fn client.CallFunc) error {
	if err := b.fp.Inject(failpoint.BrokerDropControllerRPC); err != nil {
		return err
	}
	err := b.ctrl.Call(ctx, fn)
	if err == nil {
		b.lastControllerOK.Store(time.Now().UnixNano())
	}
	return err
}

func (b *Broker) register(ctx context.Context) error {
	return b.controllerCall(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.RegisterBroker(ctx, &pb.RegisterBrokerRequest{Broker: b.self})
		if err != nil {
			return nil, "", err
		}
		return r.Error, r.LeaderHint, nil
	})
}

func (b *Broker) heartbeat(ctx context.Context) (version uint64, fenced bool, err error) {
	err = b.controllerCall(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.Heartbeat(ctx, &pb.HeartbeatRequest{BrokerId: b.id, Incarnation: b.self.Incarnation,
			MetadataVersion: b.meta.Load().Version})
		if err != nil {
			return nil, "", err
		}
		version, fenced = r.MetadataVersion, r.Fenced
		return r.Error, r.LeaderHint, nil
	})
	return version, fenced, err
}

// refreshMetadata fetches the full metadata snapshot and applies it.
func (b *Broker) refreshMetadata(ctx context.Context) error {
	var resp *pb.GetMetadataResponse
	err := b.controllerCall(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.GetMetadata(ctx, &pb.GetMetadataRequest{SinceVersion: b.meta.Load().Version})
		if err != nil {
			return nil, "", err
		}
		resp = r
		return r.Error, r.LeaderHint, nil
	})
	if err != nil {
		return err
	}
	return b.ApplyMetadata(NewSnapshot(resp.MetadataVersion, resp.Brokers, resp.Topics, resp.Partitions, b.cfg.ControllerAddrs).WithExternalControllers(b.cfg.ExternalControllers))
}

// RefreshMetadata pulls metadata from the controller now (e.g. after an
// epoch error). It is a no-op in standalone mode.
func (b *Broker) RefreshMetadata(ctx context.Context) error {
	if b.ctrl == nil {
		return nil
	}
	return b.refreshMetadata(ctx)
}

// selfFenced reports whether this broker has been out of touch with the
// controller for longer than the session timeout. By then the controller has
// (or soon will have) fenced it and elected new leaders, so it stops
// accepting writes as a leader. This shortens the window in which an
// isolated old leader accepts acks=1 writes that will later be truncated;
// acks=all safety does not depend on it.
func (b *Broker) selfFenced() bool {
	if b.ctrl == nil {
		return false
	}
	last := time.Unix(0, b.lastControllerOK.Load())
	fenced := time.Since(last) > b.cfg.SessionTimeout
	if fenced && b.selfFenceLogged.CompareAndSwap(false, true) {
		b.log.Warn("self-fencing: no controller contact within session timeout; refusing writes",
			"last_contact", last.Format(time.RFC3339Nano))
	} else if !fenced {
		b.selfFenceLogged.Store(false)
	}
	return fenced
}
