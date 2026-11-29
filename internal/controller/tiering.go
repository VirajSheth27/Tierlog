package controller

import (
	"context"
	"time"

	"tierlog/internal/tiered"
)

// tieringLoops run on every node but act only on the ready leader, and only
// when an object store is configured.
func (c *Controller) tieringLoops() {
	defer c.wg.Done()
	if c.objects == nil {
		return
	}
	ret := time.NewTicker(c.cfg.RetentionInterval)
	defer ret.Stop()
	orphan := time.NewTicker(c.cfg.OrphanScanInterval)
	defer orphan.Stop()
	for {
		select {
		case <-c.stopCh:
			return
		case <-ret.C:
			if c.IsLeader() {
				c.EnforceRetention(context.Background(), time.Now())
			}
		case <-orphan.C:
			if c.IsLeader() {
				c.CleanOrphans(context.Background(), time.Now())
			}
		}
	}
}

// EnforceRetention removes remote segments older than the topic's
// retention.ms or beyond its retention.bytes, oldest first. The order is
// metadata first, then objects: segments are marked deleting (so readers
// and the log start offset move past them), then their objects are
// deleted, then they are forgotten. A crash at any point is resumed on the
// next pass because deleting segments stay listed until removal.
func (c *Controller) EnforceRetention(ctx context.Context, now time.Time) {
	for _, rs := range c.fsm.AllRemote() {
		var expire []string
		var deleting []RemoteSegRec
		var live []RemoteSegRec
		for _, s := range rs.Segments {
			if s.Deleting {
				deleting = append(deleting, s)
			} else {
				live = append(live, s)
			}
		}
		var total int64
		for _, s := range live {
			total += s.Size
		}
		for _, s := range live {
			byTime := rs.RetentionMs > 0 && now.UnixMilli()-s.MaxTimestamp > rs.RetentionMs
			bySize := rs.RetentionBytes > 0 && total > rs.RetentionBytes
			if !byTime && !bySize {
				break // segments are ordered: everything after is newer
			}
			expire = append(expire, s.Key)
			deleting = append(deleting, s)
			total -= s.Size
		}
		if len(expire) > 0 {
			if _, err := c.propose(ctx, &Command{Type: CmdMarkRemoteDeleting, RemoteKeys: &RemoteKeysCmd{
				Topic: rs.Topic, Partition: rs.Partition, Keys: expire}}); err != nil {
				c.log.Warn("retention: mark deleting failed", "topic", rs.Topic, "partition", rs.Partition, "err", err)
				continue
			}
		}
		if len(deleting) == 0 {
			continue
		}
		var removed []string
		for _, s := range deleting {
			errLog := c.objects.Delete(ctx, s.Key+tiered.LogSuffix)
			errIdx := c.objects.Delete(ctx, s.Key+tiered.IndexSuffix)
			if errLog != nil || errIdx != nil {
				c.log.Warn("retention: delete objects failed", "key", s.Key, "err_log", errLog, "err_index", errIdx)
				continue
			}
			removed = append(removed, s.Key)
		}
		if len(removed) == 0 {
			continue
		}
		if _, err := c.propose(ctx, &Command{Type: CmdRemoveRemote, RemoteKeys: &RemoteKeysCmd{
			Topic: rs.Topic, Partition: rs.Partition, Keys: removed}}); err != nil {
			c.log.Warn("retention: remove segments failed", "err", err)
			continue
		}
		c.m.RemoteSegmentsRetentionDeleted.Add(float64(len(removed)))
		c.log.Info("retention removed remote segments", "topic", rs.Topic, "partition", rs.Partition, "segments", len(removed))
	}
}

// CleanOrphans deletes segment objects that no committed metadata refers to
// and that are older than the orphan grace period. These come from uploads
// that crashed (or lost their leadership) before the commit. The grace
// period protects uploads that are still in progress.
func (c *Controller) CleanOrphans(ctx context.Context, now time.Time) int {
	referenced := map[string]bool{}
	for _, rs := range c.fsm.AllRemote() {
		for _, s := range rs.Segments {
			referenced[s.Key] = true
		}
	}
	objs, err := c.objects.List(ctx, "")
	if err != nil {
		c.log.Warn("orphan scan: list failed", "err", err)
		return 0
	}
	deleted := 0
	for _, o := range objs {
		prefix := tiered.KeyPrefixOf(o.Key)
		if prefix == "" || referenced[prefix] || now.Sub(o.LastModified) < c.cfg.OrphanGrace {
			continue
		}
		if err := c.objects.Delete(ctx, o.Key); err != nil {
			c.log.Warn("orphan delete failed", "key", o.Key, "err", err)
			continue
		}
		deleted++
		c.m.OrphansDeleted.Inc()
		c.log.Info("deleted orphan object", "key", o.Key, "age", now.Sub(o.LastModified).String())
	}
	return deleted
}
