//go:build linux

package lazyrestore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"

	"github.com/superfly/ltx"
	"golang.org/x/sys/unix"

	"github.com/wjordan/objectstore"
	"github.com/wjordan/syzy/internal/objstore"
)

// KeepPages stops retention from deleting the objects that dbPath, a copy
// restored with m, still has to fetch pages from. While any page is
// missing it writes a list naming every object m references, under the
// prefix that owns them; once every page is on disk it removes the list
// and reports complete. bucket is the view m's keys resolve against. id
// names this copy and must be unique among copies of that prefix.
// Retention ignores a list that is not rewritten for 30 days.
func KeepPages(ctx context.Context, bucket objectstore.Bucket, id, dbPath string, m *Manifest) (complete bool, err error) {
	if id == "" {
		return false, errors.New("lazyrestore: KeepPages: empty id")
	}
	prefix, body, err := keepList(m)
	if err != nil {
		return false, err
	}
	key := prefix + objstore.KeepPrefix + id
	complete, err = allPagesPresent(dbPath, m, false)
	if err == nil && complete {
		// Removing the list must not outlive the pages through a crash.
		complete, err = allPagesPresent(dbPath, m, true)
	}
	if err != nil {
		return false, fmt.Errorf("lazyrestore: KeepPages: %w", err)
	}
	if !complete {
		if _, err := bucket.Put(ctx, key, bytes.NewReader(body), int64(len(body)), nil); err != nil {
			return false, fmt.Errorf("lazyrestore: KeepPages: put %s: %w", key, err)
		}
		return false, nil
	}
	if err := bucket.Delete(ctx, key); err != nil && !errors.Is(err, objectstore.ErrNotFound) {
		return false, fmt.Errorf("lazyrestore: KeepPages: delete %s: %w", key, err)
	}
	return true, nil
}

// keepList returns the prefix owning m's objects and the list body: every
// distinct object key, relative to that prefix.
func keepList(m *Manifest) (prefix string, body []byte, err error) {
	seen := map[string]bool{}
	for _, p := range m.Pages {
		i := strings.LastIndex(p.Key, objstore.DBPrefix)
		if i < 0 || (len(seen) > 0 && p.Key[:i] != prefix) {
			return "", nil, fmt.Errorf("lazyrestore: KeepPages: page key %q outside prefix %q", p.Key, prefix)
		}
		prefix = p.Key[:i]
		seen[p.Key[i:]] = true
	}
	keys := slices.Sorted(maps.Keys(seen))
	return prefix, []byte(strings.Join(keys, "\n") + "\n"), nil
}

// allPagesPresent reports whether no page m serves is a hole in dbPath,
// fsyncing it first when sync is set. Any hole inside a page counts, which
// matters when pages span several filesystem blocks. The lock page is
// never fetched, and pages past a shrunken file are no longer served.
func allPagesPresent(dbPath string, m *Manifest, sync bool) (bool, error) {
	f, err := os.Open(dbPath)
	if err != nil {
		return false, err
	}
	defer f.Close()
	if sync {
		if err := f.Sync(); err != nil {
			return false, err
		}
	}
	st, err := f.Stat()
	if err != nil {
		return false, err
	}
	ps := int64(m.PageSize)
	end := min(st.Size(), int64(m.CommitPages)*ps)
	lockPgno := int64(ltx.LockPgno(m.PageSize))
	for off := int64(0); off < end; off = lockPgno * ps {
		hole, err := unix.Seek(int(f.Fd()), off, unix.SEEK_HOLE)
		if err != nil {
			return false, fmt.Errorf("SEEK_HOLE %s from %d: %w", dbPath, off, err)
		}
		if hole >= end {
			return true, nil
		}
		if hole/ps+1 != lockPgno {
			return false, nil
		}
	}
	return true, nil
}
