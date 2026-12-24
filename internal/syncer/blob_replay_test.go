package syncer

import (
	"path/filepath"
	"testing"

	"github.com/wjordan/syzy/internal/metadata"
	"github.com/wjordan/syzy/internal/sqlitecatalog"
)

// A blob intent carries no bytes or key, so a late drain reads them from the
// live row. The row can be gone by then.
func TestBlobIntentAfterRowDeleted(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	app := openTestConn(t, filepath.Join(dir, "app.db"),
		`CREATE TABLE fs_data(ino INTEGER NOT NULL, chunk_index INTEGER NOT NULL,
			data BLOB NOT NULL, PRIMARY KEY(ino, chunk_index))`)
	sc, err := metadata.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	cat, err := catalog.SeedFromSchema(app, sc)
	if err != nil {
		t.Fatal(err)
	}
	app.EnableTouchJournal()
	exec := func(sql string) {
		t.Helper()
		if err := app.Exec(sql); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO fs_data(rowid, ino, chunk_index, data) VALUES(5901, 7, 0, zeroblob(1))")
	app.TouchJournalTake()
	exec("BEGIN")
	if err := app.BlobWriteAt("fs_data", "data", 5901, 0, []byte("A")); err != nil {
		t.Fatal(err)
	}
	exec("COMMIT")
	patch := append([]byte(nil), app.TouchJournalTake()...)
	exec("DELETE FROM fs_data")
	del := append([]byte(nil), app.TouchJournalTake()...)

	s := &MetaSink{cat: cat, blobRead: app}
	if err := s.buildRecordEvidence(patch, 0); err != nil || len(s.evidence) != 0 {
		t.Fatalf("patch of a deleted row: %+v, %v", s.evidence, err)
	}
	tab, ok := cat.TableBytes([]byte("fs_data"))
	if !ok {
		t.Fatal("fs_data not in catalog")
	}
	if ev, err := s.evidenceForBlobWrite(&blobWriteEntry{tab: tab, rowid: 5901, col: 2}); err != nil || ev != nil {
		t.Fatalf("blob write to a deleted row: %+v, %v", ev, err)
	}
	s = &MetaSink{cat: cat, blobRead: app}
	if err := s.buildRecordEvidence(del, 0); err != nil || len(s.evidence) != 1 || s.evidence[0].op != evOpDelete {
		t.Fatalf("the delete must still replicate: %+v, %v", s.evidence, err)
	}
}

func TestReadRowPKWithRowidColumn(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	app := openTestConn(t, filepath.Join(dir, "app.db"),
		`CREATE TABLE b(k TEXT PRIMARY KEY NOT NULL, rowid INT, data BLOB)`)
	sc, err := metadata.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	cat, err := catalog.SeedFromSchema(app, sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Exec("INSERT INTO b VALUES('a', 99, x'00')"); err != nil {
		t.Fatal(err)
	}
	tab, _ := cat.Table("b")
	if _, err := readRowPK(app, tab, 1); err != nil {
		t.Fatal(err)
	}
}
