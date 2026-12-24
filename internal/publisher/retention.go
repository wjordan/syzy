package publisher

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wjordan/objectstore"
	"github.com/wjordan/syzy/internal/objstore"
)

// deleteConcurrency bounds parallel object deletes within a sweep. Object-store
// DELETE is round-trip-bound, so serial deletion of the tens of thousands of
// objects a sweep can reclaim takes hours; fanning out cuts that to minutes.
const deleteConcurrency = 32

// remove deletes the keys not named in kept, or only counts them in a dry run.
// Deletes run with bounded concurrency, and ErrNotFound counts as a
// successful delete (idempotent — a concurrent sweep may have removed it).
// Returns the number deleted and the first error; on error it stops launching
// new deletes and waits for in-flight ones to finish.
func (r *Retention) remove(ctx context.Context, keys []string, kept map[string]bool) (int, error) {
	keys = slices.DeleteFunc(keys, func(k string) bool { return kept[k] })
	if r.DryRun || len(keys) == 0 {
		return len(keys), nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		deleted  atomic.Int64
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	sem := make(chan struct{}, deleteConcurrency)
	for _, key := range keys {
		if ctx.Err() != nil {
			break
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(k string) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := r.Backend.Delete(ctx, k); err != nil && !errors.Is(err, objectstore.ErrNotFound) {
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("delete %s: %w", k, err)
					cancel()
				}
				mu.Unlock()
				return
			}
			deleted.Add(1)
		}(key)
	}
	wg.Wait()
	return int(deleted.Load()), firstErr
}

// Retention deletes superseded objects from the bucket. Per stream (db/
// and metadata/), the anchor is the newest baseline at or below HEAD's
// whose object is older than Grace:
//
//  1. L0 files are eligible when an L1 file older than Grace covers
//     their TXID range, or when their max TXID is at/below the anchor.
//  2. L1 files are eligible when their max TXID is at/below the anchor.
//  3. Baselines are eligible when their TXID is below the anchor.
//
// Timing from the anchor's own upload, not HEAD's, keeps a replaced
// baseline and its chain for Grace after its replacement was written, so
// in-flight readers (a Litestream-follower mid-stream, a restore that
// just LISTed) finish, while a database rebaselined more often than
// Grace is still reclaimed. Keys named on a keep list are never deleted.
type Retention struct {
	Backend objectstore.Bucket
	Grace   time.Duration
	DryRun  bool
}

// Result summarizes what one Sweep did or would have done.
type Result struct {
	L0Deleted       int
	L1Deleted       int
	BaselineDeleted int // superseded <stream>0009/ baselines below the active one
	MetadataDeleted int // retained in the public status shape; always zero
}

// Sweep runs one retention pass over both streams.
func (r *Retention) Sweep(ctx context.Context) (Result, error) {
	if r.Grace <= 0 {
		r.Grace = 24 * time.Hour
	}
	now := time.Now()
	cutoff := now.Add(-r.Grace)

	head, _, err := objstore.LoadHEAD(ctx, r.Backend)
	if err != nil && !errors.Is(err, objstore.ErrNoHEAD) {
		return Result{}, err
	}
	kept, err := r.keptKeys(ctx, now)
	if err != nil {
		return Result{}, err
	}

	res := Result{}

	// LTX-stream rules come from HEAD.
	if head != nil {
		for _, sweep := range []struct {
			prefix   string
			baseline *objstore.Baseline
		}{
			{objstore.DBPrefix, head.Baseline},
			{objstore.MetadataPrefix, head.MetaBaseline},
		} {
			l0, l1, bl, err := r.streamSweep(ctx, sweep.prefix, baselineOrZero(sweep.baseline), cutoff, kept)
			if err != nil {
				return res, err
			}
			res.L0Deleted += l0
			res.L1Deleted += l1
			res.BaselineDeleted += bl
		}
	}

	return res, nil
}

func baselineOrZero(b *objstore.Baseline) uint64 {
	if b == nil {
		return 0
	}
	return b.TXID
}

// keepListTTL bounds how long a list that nobody rewrites pins objects.
const keepListTTL = 30 * 24 * time.Hour

// keptKeys returns every key named on a live keep list and deletes lists
// older than keepListTTL. A failure to list or read any list fails the
// sweep before it deletes anything.
func (r *Retention) keptKeys(ctx context.Context, now time.Time) (map[string]bool, error) {
	kept := map[string]bool{}
	var expired []string
	for startAfter := ""; ; {
		page, err := r.Backend.List(ctx, objstore.KeepPrefix, startAfter)
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", objstore.KeepPrefix, err)
		}
		if len(page) == 0 {
			break
		}
		for _, o := range page {
			if now.Sub(o.LastModified) > keepListTTL {
				expired = append(expired, o.Key)
				continue
			}
			rc, _, err := r.Backend.Get(ctx, o.Key)
			if err != nil {
				return nil, fmt.Errorf("get %s: %w", o.Key, err)
			}
			body, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", o.Key, err)
			}
			for _, k := range strings.Fields(string(body)) {
				kept[k] = true
			}
		}
		startAfter = page[len(page)-1].Key
	}
	if _, err := r.remove(ctx, expired, nil); err != nil {
		return nil, err
	}
	return kept, nil
}

// streamSweep applies the per-stream rules for one stream prefix.
func (r *Retention) streamSweep(ctx context.Context, streamPrefix string, headTXID uint64, cutoff time.Time, kept map[string]bool) (l0Deleted, l1Deleted, baselineDeleted int, err error) {
	baselines, err := objstore.ListLTX(ctx, r.Backend, streamPrefix, objstore.BaselineLevel)
	if err != nil {
		return 0, 0, 0, err
	}
	var anchor uint64
	for _, f := range baselines {
		if f.MaxTXID <= headTXID && f.MaxTXID > anchor && !f.Modified.After(cutoff) {
			anchor = f.MaxTXID
		}
	}

	l1, err := objstore.ListLTX(ctx, r.Backend, streamPrefix, objstore.L1Level)
	if err != nil {
		return 0, 0, 0, err
	}
	sortLTXFiles(l1)
	agedL1Coverage := newLTXCoverage(l1, func(f objstore.LTXFile) bool {
		// Restore skips an L1 that starts at or below its baseline, so one
		// crossing a baseline does not replace the L0s above it.
		crosses := slices.ContainsFunc(baselines, func(b objstore.LTXFile) bool {
			return f.MinTXID <= b.MaxTXID && b.MaxTXID < f.MaxTXID
		})
		return !crosses && !f.Modified.After(cutoff)
	})

	l0, err := objstore.ListLTX(ctx, r.Backend, streamPrefix, objstore.L0Level)
	if err != nil {
		return 0, 0, 0, err
	}

	var l0Keys []string
	for _, f := range l0 {
		if f.MaxTXID <= anchor || agedL1Coverage.Covers(f.MinTXID, f.MaxTXID) {
			l0Keys = append(l0Keys, f.Key)
		}
	}
	if l0Deleted, err = r.remove(ctx, l0Keys, kept); err != nil {
		return l0Deleted, 0, 0, err
	}

	var l1Keys []string
	for _, f := range l1 {
		if f.MaxTXID <= anchor {
			l1Keys = append(l1Keys, f.Key)
		}
	}
	if l1Deleted, err = r.remove(ctx, l1Keys, kept); err != nil {
		return l0Deleted, l1Deleted, 0, err
	}

	// HEAD references only the current baseline, so no other rule reclaims
	// the baseline level.
	var blKeys []string
	for _, f := range baselines {
		if f.MaxTXID < anchor {
			blKeys = append(blKeys, f.Key)
		}
	}
	baselineDeleted, err = r.remove(ctx, blKeys, kept)
	return l0Deleted, l1Deleted, baselineDeleted, err
}

// retentionSweepInterval picks how often the retention loop runs:
// hourly, but never longer than the grace window (so a short grace —
// e.g. in tests — still sweeps promptly).
func retentionSweepInterval(grace time.Duration) time.Duration {
	const def = time.Hour
	if grace > 0 && grace < def {
		return grace
	}
	return def
}

// runRetentionLoop drives Sweep on a tick until ctx cancels. Wired
// into Publisher; default tick = Grace duration (so the loop runs
// once per grace window).
func (p *Publisher) runRetentionLoop(ctx context.Context, grace, interval time.Duration) {
	if interval <= 0 || grace <= 0 {
		return
	}
	r := &Retention{Backend: p.mutationBackend(), Grace: grace}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			mutationCtx, done, err := p.leaseMutationContext(ctx)
			if err != nil {
				return
			}
			t0 := time.Now()
			res, err := r.Sweep(mutationCtx)
			if err != nil && errors.Is(err, context.Canceled) {
				done()
				return
			}
			p.stats.recordRetention(res, time.Since(t0), err)
			if err != nil {
				p.cfg.Logger.Warn("retention: sweep failed", "err", err)
			} else if res.L0Deleted+res.L1Deleted+res.BaselineDeleted+res.MetadataDeleted > 0 {
				p.cfg.Logger.Info("retention: swept",
					"l0_deleted", res.L0Deleted,
					"l1_deleted", res.L1Deleted,
					"baseline_deleted", res.BaselineDeleted,
					"metadata_deleted", res.MetadataDeleted)
			}
			done()
		}
	}
}
