package publisher_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wjordan/objectstore"
	"github.com/wjordan/syzy/internal/objstore"
	"github.com/wjordan/syzy/internal/publisher"
)

func exists(t *testing.T, be objectstore.Bucket, key string) bool {
	t.Helper()
	_, err := be.Stat(context.Background(), key)
	if err == nil {
		return true
	}
	if errors.Is(err, objectstore.ErrNotFound) || strings.Contains(err.Error(), "not found") {
		return false
	}
	t.Fatalf("stat %s: %v", key, err)
	return false
}

// putBaseline writes a placeholder baseline object at <stream>0009/<txid>-<txid>.
func putBaseline(t *testing.T, be objectstore.Bucket, stream string, txid uint64) string {
	t.Helper()
	return putLTX(t, be, stream, objstore.BaselineLevel, txid, txid)
}

func putLTX(t *testing.T, be objectstore.Bucket, stream string, level int, minTXID, maxTXID uint64) string {
	t.Helper()
	return putObject(t, be, objstore.LTXKey(stream, level, minTXID, maxTXID), "x")
}

func putObject(t *testing.T, be objectstore.Bucket, key, body string) string {
	t.Helper()
	if _, err := be.Put(context.Background(), key, strings.NewReader(body), int64(len(body)), nil); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
	return key
}

// age backdates key's LastModified in an FS bucket rooted at root.
func age(t *testing.T, root, key string, d time.Duration) {
	t.Helper()
	when := time.Now().Add(-d)
	if err := os.Chtimes(filepath.Join(root, filepath.FromSlash(key)), when, when); err != nil {
		t.Fatal(err)
	}
}

func sweep(t *testing.T, be objectstore.Bucket) {
	t.Helper()
	if _, err := (&publisher.Retention{Backend: be, Grace: 24 * time.Hour}).Sweep(context.Background()); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
}

func wantKept(t *testing.T, be objectstore.Bucket, keep bool, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if got := exists(t, be, k); got != keep {
			t.Errorf("%s exists = %t, want %t", k, got, keep)
		}
	}
}

// TestSweepKeepsReplacedBaselineForGrace: a replaced baseline and the
// change files after it stay until its replacement is Grace old, whatever
// HEAD's build time says, so frequent rebaselines still get reclaimed.
func TestSweepKeepsReplacedBaselineForGrace(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	be, _ := objectstore.OpenFS(root)
	old := putBaseline(t, be, objstore.DBPrefix, 100)
	l1 := putLTX(t, be, objstore.DBPrefix, objstore.L1Level, 101, 150)
	age(t, root, old, 48*time.Hour)
	age(t, root, l1, 48*time.Hour)
	cur := putBaseline(t, be, objstore.DBPrefix, 200)
	writeHEAD(t, be, 200, 200)

	sweep(t, be)
	wantKept(t, be, true, old, l1, cur)

	age(t, root, cur, 25*time.Hour)
	sweep(t, be)
	wantKept(t, be, false, old, l1)
	wantKept(t, be, true, cur)

	// Rebaselined every 12h: only copies replaced more than Grace ago go.
	root = t.TempDir()
	be, _ = objectstore.OpenFS(root)
	var keys []string
	for i, ago := range []time.Duration{60 * time.Hour, 36 * time.Hour, 12 * time.Hour, time.Minute} {
		keys = append(keys, putBaseline(t, be, objstore.DBPrefix, uint64(i+1)*100))
		age(t, root, keys[i], ago)
	}
	writeHEAD(t, be, 400, 400)
	sweep(t, be)
	wantKept(t, be, false, keys[0])
	wantKept(t, be, true, keys[1:]...)
}

// TestSweepIgnoresUnpromotedBaseline: a baseline above HEAD's, however old,
// never anchors a deletion.
func TestSweepIgnoresUnpromotedBaseline(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	be, _ := objectstore.OpenFS(root)
	keys := []string{
		putBaseline(t, be, objstore.DBPrefix, 100),
		putLTX(t, be, objstore.DBPrefix, objstore.L1Level, 101, 200),
		putLTX(t, be, objstore.DBPrefix, objstore.L0Level, 201, 201),
		putBaseline(t, be, objstore.DBPrefix, 400),
	}
	for _, k := range keys {
		age(t, root, k, 48*time.Hour)
	}
	writeHEAD(t, be, 100, 100)
	sweep(t, be)
	wantKept(t, be, true, keys...)
}

// TestSweepKeepsL0AboveBaselineUnderCrossingL1: an L1 merged while a new
// baseline was uploading can start below it. Restore lists only files that
// start after the baseline, so it still needs the L0s above it.
func TestSweepKeepsL0AboveBaselineUnderCrossingL1(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	be, _ := objectstore.OpenFS(root)
	cur := putBaseline(t, be, objstore.DBPrefix, 200)
	crossing := putLTX(t, be, objstore.DBPrefix, objstore.L1Level, 101, 260)
	above := putLTX(t, be, objstore.DBPrefix, objstore.L0Level, 201, 260)
	for _, k := range []string{cur, crossing, above} {
		age(t, root, k, 48*time.Hour)
	}
	writeHEAD(t, be, 200, 200)
	sweep(t, be)
	wantKept(t, be, true, cur, crossing, above)

	// A restore that began before HEAD moved on still needs it.
	next := putBaseline(t, be, objstore.DBPrefix, 300)
	writeHEAD(t, be, 300, 300)
	sweep(t, be)
	wantKept(t, be, true, cur, above, next)
}

// failingGet fails every read of key.
type failingGet struct {
	objectstore.Bucket
	key string
}

func (b failingGet) Get(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if key == b.key {
		return nil, "", errors.New("injected read failure")
	}
	return b.Bucket.Get(ctx, key)
}

// TestSweepKeepLists: an unreadable list stops every deletion; a list not
// rewritten for 30 days is ignored and removed.
func TestSweepKeepLists(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	be, _ := objectstore.OpenFS(root)
	old := putBaseline(t, be, objstore.DBPrefix, 100)
	cur := putBaseline(t, be, objstore.DBPrefix, 200)
	age(t, root, old, 48*time.Hour)
	age(t, root, cur, 48*time.Hour)
	writeHEAD(t, be, 200, 200)
	list := putObject(t, be, objstore.KeepPrefix+"copy", old+"\n")

	if _, err := (&publisher.Retention{Backend: failingGet{be, list}, Grace: 24 * time.Hour}).Sweep(context.Background()); err == nil {
		t.Error("Sweep with an unreadable list succeeded, want error")
	}
	wantKept(t, be, true, old, list)

	age(t, root, list, 31*24*time.Hour)
	sweep(t, be)
	wantKept(t, be, false, old, list)
	wantKept(t, be, true, cur)
}

// writeHEAD stamps a HEAD whose db/meta baselines sit at the given TXIDs.
func writeHEAD(t *testing.T, be objectstore.Bucket, dbTXID, metaTXID uint64) {
	t.Helper()
	head := &objstore.HEAD{
		Version:   objstore.HEADVersion,
		ClusterID: "test-cluster",
		Baseline: &objstore.Baseline{
			TXID:   dbTXID,
			LTXRef: objstore.FileRef{Key: objstore.LTXKey(objstore.DBPrefix, objstore.BaselineLevel, dbTXID, dbTXID)},
		},
		MetaBaseline: &objstore.Baseline{
			TXID:   metaTXID,
			LTXRef: objstore.FileRef{Key: objstore.LTXKey(objstore.MetadataPrefix, objstore.BaselineLevel, metaTXID, metaTXID)},
		},
	}
	if _, err := objstore.CASHead(context.Background(), be, head, nil); err != nil {
		t.Fatalf("CASHead: %v", err)
	}
}

// TestBaselineSweep: superseded baselines (TXID below the active HEAD baseline,
// aged past grace) are deleted on both streams; the active baseline and any
// newer one are kept. Regression for the leak where every rebaseline orphaned
// the prior baseline forever (retention had no baseline-level rule).
func TestBaselineSweep(t *testing.T) {
	be, err := objectstore.OpenFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// db stream: 100, 200 superseded; 300 active (HEAD); 400 newer-than-HEAD.
	dbOld1 := putBaseline(t, be, objstore.DBPrefix, 100)
	dbOld2 := putBaseline(t, be, objstore.DBPrefix, 200)
	dbCur := putBaseline(t, be, objstore.DBPrefix, 300)
	dbNewer := putBaseline(t, be, objstore.DBPrefix, 400)
	// meta stream: 250 superseded; 300 active.
	metaOld := putBaseline(t, be, objstore.MetadataPrefix, 250)
	metaCur := putBaseline(t, be, objstore.MetadataPrefix, 300)

	writeHEAD(t, be, 300, 300)

	r := &publisher.Retention{Backend: be, Grace: time.Nanosecond} // all aged
	res, err := r.Sweep(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.BaselineDeleted != 3 { // dbOld1, dbOld2, metaOld
		t.Errorf("BaselineDeleted = %d, want 3", res.BaselineDeleted)
	}
	for _, k := range []string{dbOld1, dbOld2, metaOld} {
		if exists(t, be, k) {
			t.Errorf("superseded baseline %s should be deleted", k)
		}
	}
	for _, k := range []string{dbCur, dbNewer, metaCur} {
		if !exists(t, be, k) {
			t.Errorf("active/newer baseline %s must be kept", k)
		}
	}
}

// TestBaselineSweepGrace: a superseded baseline within the grace window is kept.
func TestBaselineSweepGrace(t *testing.T) {
	be, err := objectstore.OpenFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	old := putBaseline(t, be, objstore.DBPrefix, 100)
	putBaseline(t, be, objstore.DBPrefix, 300)
	writeHEAD(t, be, 300, 300)

	r := &publisher.Retention{Backend: be, Grace: time.Hour} // freshly written -> within grace
	res, err := r.Sweep(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.BaselineDeleted != 0 {
		t.Errorf("BaselineDeleted = %d, want 0 (within grace)", res.BaselineDeleted)
	}
	if !exists(t, be, old) {
		t.Error("superseded baseline within grace must be kept")
	}
}

// TestBaselineSweepDryRun: counts but does not delete.
func TestBaselineSweepDryRun(t *testing.T) {
	be, err := objectstore.OpenFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	old := putBaseline(t, be, objstore.DBPrefix, 100)
	putBaseline(t, be, objstore.DBPrefix, 300)
	writeHEAD(t, be, 300, 300)

	r := &publisher.Retention{Backend: be, Grace: time.Nanosecond, DryRun: true}
	res, err := r.Sweep(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.BaselineDeleted != 1 {
		t.Errorf("BaselineDeleted = %d, want 1", res.BaselineDeleted)
	}
	if !exists(t, be, old) {
		t.Error("dry-run must not delete")
	}
}
