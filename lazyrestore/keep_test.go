//go:build linux

package lazyrestore_test

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wjordan/objectstore"
	"github.com/wjordan/syzy/internal/objstore"
	"github.com/wjordan/syzy/internal/publisher"
	"github.com/wjordan/syzy/lazyrestore"
)

func ageAll(t *testing.T, root string, d time.Duration) {
	t.Helper()
	when := time.Now().Add(-d)
	err := filepath.WalkDir(root, func(path string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		return os.Chtimes(path, when, when)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestKeepPagesSurvivesRebaseline: a lazy copy's unfetched page stays
// readable after its baseline is replaced and swept past Grace, but only
// while its keep list exists.
func TestKeepPagesSurvivesRebaseline(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	be, err := objectstore.OpenFS(root)
	if err != nil {
		t.Fatal(err)
	}
	publishSourceBucket(t, be, filepath.Join(t.TempDir(), "src.db"))
	dst := filepath.Join(t.TempDir(), "shared.db")
	m, err := lazyrestore.Prepare(ctx, dst, be, "")
	if err != nil || m == nil {
		t.Fatalf("Prepare: %v, %v", m, err)
	}
	if m.CommitPages < 2 {
		t.Fatalf("CommitPages = %d, want a page left to fetch", m.CommitPages)
	}
	if complete, err := lazyrestore.KeepPages(ctx, be, "copy", dst, m); err != nil || complete {
		t.Fatalf("KeepPages = %t, %v; want incomplete", complete, err)
	}

	// Replace the full copy far above the copy's pin and age everything.
	head, _, err := objstore.LoadHEAD(ctx, be)
	if err != nil {
		t.Fatal(err)
	}
	txid := head.Baseline.TXID + 1000
	key := objstore.LTXKey(objstore.DBPrefix, objstore.BaselineLevel, txid, txid)
	if _, err := objstore.PublishLTX(ctx, be, objstore.DBPrefix, objstore.BaselineLevel, txid, txid, []byte("x")); err != nil {
		t.Fatal(err)
	}
	head.Baseline = &objstore.Baseline{TXID: txid, LTXRef: objstore.FileRef{Key: key}}
	if _, err := objstore.CASHead(ctx, be, head, nil); err != nil {
		t.Fatal(err)
	}
	ageAll(t, root, 48*time.Hour)
	r := &publisher.Retention{Backend: be, Grace: 24 * time.Hour}

	if _, err := r.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := m.FetchPage(ctx, be, 2); err != nil {
		t.Fatalf("FetchPage with a keep list: %v", err)
	}

	if err := be.Delete(ctx, objstore.KeepPrefix+"copy"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := m.FetchPage(ctx, be, 2); err == nil {
		t.Fatal("FetchPage without a keep list succeeded; sweep kept the replaced baseline")
	}
}

// TestKeepPagesRemovesListWhenComplete: a fork's list lives under the
// parent prefix and goes only once the last page is on disk.
func TestKeepPagesRemovesListWhenComplete(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	be, err := objectstore.OpenFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	publishSourceBucket(t, objectstore.Prefixed(be, "parent/"), filepath.Join(t.TempDir(), "src.db"))
	dir := filepath.Join(t.TempDir(), "child")
	m, err := lazyrestore.Fork(ctx, lazyrestore.ForkConfig{
		SourcePrefix: "parent/", Bucket: be, DestinationDir: dir, DatabaseName: "shared.db",
	})
	if err != nil || m == nil {
		t.Fatalf("Fork: %v, %v", m, err)
	}
	if m.CommitPages < 2 {
		t.Fatalf("CommitPages = %d, want a page left to fetch", m.CommitPages)
	}
	dbPath := filepath.Join(dir, "shared.db")
	list := "parent/" + objstore.KeepPrefix + "child"
	keep := func() bool {
		t.Helper()
		complete, err := lazyrestore.KeepPages(ctx, be, "child", dbPath, m)
		if err != nil {
			t.Fatalf("KeepPages: %v", err)
		}
		if _, err := be.Stat(ctx, list); (err == nil) == complete {
			t.Fatalf("complete = %t but list stat err = %v", complete, err)
		}
		return complete
	}
	if keep() {
		t.Fatal("fresh fork reported complete")
	}

	f, err := os.OpenFile(dbPath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for pgno := uint32(2); pgno <= m.CommitPages; pgno++ {
		if pgno == m.CommitPages {
			// A file ending inside the missing page still has it missing.
			for _, size := range []int64{int64(pgno) * int64(m.PageSize), int64(pgno-1)*int64(m.PageSize) + 1} {
				if err := f.Truncate(size); err != nil {
					t.Fatal(err)
				}
				if keep() {
					t.Fatalf("complete at %d bytes with the last page missing", size)
				}
			}
		}
		data, err := m.FetchPage(ctx, be, pgno)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt(data, int64(pgno-1)*int64(m.PageSize)); err != nil {
			t.Fatal(err)
		}
	}
	if !keep() {
		t.Fatal("incomplete with every page present")
	}
}
