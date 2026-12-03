package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func fixture(id, epoch int64) Input {
	key := fmt.Sprintf("execute-%d", id)
	body, _ := json.Marshal(generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: key, UnitID: 1000 + id, AttemptID: id, ExecutorID: "node-a", Epoch: epoch,
		ManifestID: 101, Digest: fmt.Sprintf("%x", sha256.Sum256([]byte("fixture-manifest"))), PlanKey: int(id - 1)})
	return Input{key, body}
}

func openFixture(t *testing.T, path string) *Receiver {
	t.Helper()
	r, err := OpenReceiver(context.Background(), Config{Path: path, ExecutorID: "node-a", BusyTimeout: 100 * time.Millisecond})
	must(t, err)
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func TestJournalLifecycleAndEpoch(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "journal.sqlite")
	legacy, err := Open(ctx, path)
	must(t, err)
	_, err = legacy.Exec("INSERT INTO wp2_journal_probe VALUES ('probe','history')")
	must(t, err)
	must(t, legacy.Close())
	r := openFixture(t, path)
	var version, busy, checkpoint, foreignKeys int
	must(t, r.db.QueryRow("PRAGMA user_version").Scan(&version))
	must(t, r.db.QueryRow("PRAGMA busy_timeout").Scan(&busy))
	must(t, r.db.QueryRow("PRAGMA wal_autocheckpoint").Scan(&checkpoint))
	must(t, r.db.QueryRow("PRAGMA foreign_keys").Scan(&foreignKeys))
	mode, syncMode, err := r.Settings(ctx)
	must(t, err)
	if mode != "wal" || syncMode != 2 || version != 4 || busy != 100 || checkpoint != 1000 || foreignKeys != 1 || len(r.VolumeID()) != 32 {
		t.Fatal(mode, syncMode, version, busy, checkpoint, foreignKeys, r.VolumeID())
	}
	t.Logf("Journal 实际 pragma: mode=%s sync=%d schema=%d busy_ms=%d checkpoint=%d foreign_keys=%d", mode, syncMode, version, busy, checkpoint, foreignKeys)
	out, _, err := r.ReceiveBatch(ctx, 2, []Input{fixture(1, 2), fixture(2, 1), fixture(3, 3)})
	must(t, err)
	if out[0].Status != Stored || out[1].Status != NeedsReconcile || out[2].Status != FutureEpoch ||
		!out[0].AckEligible() || out[1].AckEligible() || out[2].AckEligible() || !out[1].Persisted() || out[2].Persisted() {
		t.Fatal(out)
	}
	pending, err := r.Pending(ctx, 2, 0, 1)
	must(t, err)
	if len(pending) != 1 || pending[0].Envelope.MessageID != "execute-1" {
		t.Fatal(pending)
	}
	more, err := r.Pending(ctx, 2, pending[0].Seq, 1)
	must(t, err)
	if len(more) != 0 {
		t.Fatal(more)
	}
	_, err = r.Lookup(ctx, "execute-3")
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	first, err := r.Lookup(ctx, "execute-1")
	must(t, err)
	_, err = r.db.Exec("UPDATE journal_receipts SET state='REGISTERED' WHERE message_id='execute-1'")
	must(t, err)
	must(t, r.Close())
	must(t, r.Close())
	if _, err = r.Receive(ctx, 2, fixture(4, 2)); err == nil {
		t.Fatal("已关闭库仍接收")
	}
	other, err := OpenReceiver(ctx, Config{Path: path, ExecutorID: "node-b"})
	if other != nil || !errors.Is(err, ErrIdentity) {
		t.Fatal(other, err)
	}
	reopened := openFixture(t, path)
	if reopened.VolumeID() != r.VolumeID() {
		t.Fatal("卷 ID 改变")
	}
	out, _, err = reopened.ReceiveBatch(ctx, 2, []Input{fixture(1, 2), fixture(2, 1)})
	must(t, err)
	if out[0].Status != Duplicate || out[1].Status != NeedsReconcile {
		t.Fatal(out)
	}
	after, err := reopened.Lookup(ctx, "execute-1")
	must(t, err)
	if after.State != "REGISTERED" || after.StoredAt != first.StoredAt || !bytes.Equal(after.Body, first.Body) {
		t.Fatal(after, first)
	}
	var old string
	must(t, reopened.db.QueryRow("SELECT payload FROM wp2_journal_probe WHERE id='probe'").Scan(&old))
	if old != "history" {
		t.Fatal(old)
	}
}

func TestJournalValidationAndConflict(t *testing.T) {
	ctx := context.Background()
	r := openFixture(t, filepath.Join(t.TempDir(), "db.sqlite"))
	valid := fixture(1, 1)
	replace := func(old, new string) Input {
		return Input{valid.MessageID, bytes.ReplaceAll(valid.Body, []byte(old), []byte(new))}
	}
	in := []Input{valid, valid, replace("1001", "1002"), fixture(2, 1),
		replace(`,"plan_key":0`, ""), replace(`"plan_key":0`, `"plan_key":null`), replace("node-a", "node-b"),
		replace(`"protocol_version":1`, `"protocol_version":2`), replace(`"plan_key":0`, `"plan_key":0,"plan_key":1`),
		{"other", valid.Body}, {valid.MessageID, []byte{0xff}}, {valid.MessageID, []byte("{")},
		{valid.MessageID, append(append([]byte{}, valid.Body...), []byte(" true")...)},
		{valid.MessageID, append([]byte(" "), valid.Body...)},
		fixture(1, 2),
	}
	out, _, err := r.ReceiveBatch(ctx, 1, in)
	must(t, err)
	for i, want := range []Status{Stored, Duplicate, Conflict, Stored, Invalid, Invalid, Invalid, Invalid, Invalid, Invalid, Invalid, Invalid, Invalid, Conflict, Conflict} {
		if out[i].Status != want || out[i].MessageID != in[i].MessageID {
			t.Fatal(i, want, out[i])
		}
	}
	original, err := r.Lookup(ctx, valid.MessageID)
	must(t, err)
	if !bytes.Equal(original.Body, valid.Body) {
		t.Fatal(original)
	}
	var conflicts int
	must(t, r.db.QueryRow("SELECT COUNT(*) FROM journal_conflicts").Scan(&conflicts))
	if conflicts != 1 {
		t.Fatal(conflicts)
	}
}

func TestJournalConcurrentAndRollback(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "db.sqlite")
	r := openFixture(t, path)
	var wg sync.WaitGroup
	results := make(chan Result, 16)
	errs := make(chan error, 16)
	for i := range 16 {
		wg.Go(func() {
			id := int64(1)
			if i >= 8 {
				id = int64(i)
			}
			out, err := r.Receive(ctx, 1, fixture(id, 1))
			errs <- err
			results <- out
		})
	}
	wg.Wait()
	stored, duplicates := 0, 0
	for range 16 {
		must(t, <-errs)
		switch (<-results).Status {
		case Stored:
			stored++
		case Duplicate:
			duplicates++
		}
	}
	if stored != 9 || duplicates != 7 {
		t.Fatal(stored, duplicates)
	}
	_, err := r.db.Exec(`CREATE TRIGGER injected_failure BEFORE INSERT ON journal_receipts WHEN NEW.message_id='execute-41'
 BEGIN SELECT RAISE(ABORT,'fixture write failure'); END`)
	must(t, err)
	out, _, err := r.ReceiveBatch(ctx, 1, []Input{fixture(40, 1), fixture(41, 1)})
	if err == nil || out != nil {
		t.Fatal(err, out)
	}
	_, err = r.Lookup(ctx, "execute-40")
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	// 外键延迟到 COMMIT 检查，在驱动真实拒绝提交时确保不暴露成功。
	_, err = r.db.Exec(`CREATE TABLE fixture_parent (id INTEGER PRIMARY KEY);
 CREATE TABLE fixture_child (id INTEGER REFERENCES fixture_parent(id) DEFERRABLE INITIALLY DEFERRED);
 CREATE TRIGGER injected_commit AFTER INSERT ON journal_receipts WHEN NEW.message_id='execute-44'
 BEGIN INSERT INTO fixture_child VALUES(1); END`)
	must(t, err)
	out, _, err = r.ReceiveBatch(ctx, 1, []Input{fixture(43, 1), fixture(44, 1)})
	if !errors.Is(err, ErrCommitUnknown) || out != nil {
		t.Fatal(err, out)
	}
	reopened := openFixture(t, path)
	_, err = reopened.Lookup(ctx, "execute-43")
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	blocker, err := openDB(ctx, path, 100)
	must(t, err)
	defer blocker.Close()
	tx, err := blocker.BeginTx(ctx, nil)
	must(t, err)
	defer tx.Rollback()
	_, err = tx.Exec("UPDATE journal_identity SET volume_id=volume_id")
	must(t, err)
	out, _, err = reopened.ReceiveBatch(ctx, 1, []Input{fixture(45, 1)})
	if !errors.Is(err, ErrBusy) || out != nil {
		t.Fatal(err, out)
	}
	stop, cancel := context.WithCancel(ctx)
	cancel()
	if out, _, err = reopened.ReceiveBatch(stop, 1, []Input{fixture(45, 1)}); !errors.Is(err, context.Canceled) || out != nil {
		t.Fatal(err, out)
	}
	must(t, tx.Rollback())
	newResult, err := reopened.Receive(ctx, 1, fixture(45, 1))
	must(t, err)
	if newResult.Status != Stored {
		t.Fatal(newResult)
	}
}
