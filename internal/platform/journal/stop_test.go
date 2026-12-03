package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

func testStop(attempt int64, launch string) StopIntent {
	return StopIntent{JobID: 101, UnitID: 1000 + attempt, AttemptID: attempt, Epoch: 1, Version: 1, Instance: "inst", Launch: launch,
		Request: "stop-original", Source: "OPERATOR", Reason: "operator stop", AcceptedAt: "2026-12-03T05:00:00.000000Z"}
}

func registeredStopReceipt(t *testing.T, r *Receiver, id int64) Receipt {
	t.Helper()
	ctx := t.Context()
	in := fixture(id, 1)
	_, err := r.Receive(ctx, 1, in)
	must(t, err)
	x, err := r.Lookup(ctx, in.MessageID)
	must(t, err)
	must(t, r.ApplyControl(ctx, x, "REGISTERED", false, "", ""))
	x.State = "REGISTERED"
	return x
}

func TestStopJournalOwnershipAndRecovery(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "stop.sqlite")
	r := openFixture(t, path)
	first := registeredStopReceipt(t, r, 1)
	unresolved := registeredStopReceipt(t, r, 2)
	proven := registeredStopReceipt(t, r, 3)
	finished := registeredStopReceipt(t, r, 4)
	for _, x := range []Receipt{first, unresolved, proven, finished} {
		must(t, r.ApplyControl(ctx, x, "AUTHORIZED", false, "req", fmt.Sprint(x.Envelope.AttemptID)))
	}
	must(t, r.BeginExecution(ctx, unresolved.Seq, "2", "inst", "work-2", 10, 1000, 200))
	must(t, r.BeginExecution(ctx, proven.Seq, "3", "inst", "work-3", 10, 1000, 200))
	must(t, r.BeginExecution(ctx, finished.Seq, "4", "inst", "work-4", 10, 1000, 200))
	must(t, r.ExecutionStarted(ctx, finished.Seq, "4", 42, 11))
	must(t, r.FinishObservedExecution(ctx, finished.Seq, "4", ExecutionResult{Outcome: "SUCCESS", EndedUS: 13, GroupStopped: true},
		ProcessObservation{PID: 42, RootExited: true, RootReaped: true, GroupGone: true, ObservedUS: 12}))
	_, oldBody, oldSHA, err := r.ExecutionEvidence(ctx, finished.Seq)
	must(t, err)
	digest := sha256.Sum256([]byte("accepted T8"))
	must(t, r.ConfirmReport(ctx, finished.Seq, "4", oldSHA, digest[:], 14))
	for id := int64(1); id <= 5; id++ {
		launch := fmt.Sprint(id)
		if id == 5 {
			launch = ""
		}
		must(t, r.ApplyStop(ctx, testStop(id, launch), 20))
		must(t, r.ApplyStop(ctx, testStop(id, launch), 21))
	}
	mismatch := testStop(1, "wrong-launch")
	if err = r.ApplyStop(ctx, mismatch, 22); !errors.Is(err, ErrStopConflict) {
		t.Fatal(err)
	}
	mismatch = testStop(1, "1")
	mismatch.Instance = "wrong"
	if err = r.ApplyStop(ctx, mismatch, 23); !errors.Is(err, ErrStopConflict) {
		t.Fatal(err)
	}
	x, err := r.Lookup(ctx, first.Envelope.MessageID)
	must(t, err)
	if x.State != "STOPPED_BEFORE_START" {
		t.Fatal(x.State)
	}
	x, err = r.Lookup(ctx, unresolved.Envelope.MessageID)
	must(t, err)
	if x.State != "LAUNCH_INTENT" {
		t.Fatal(x.State)
	}
	closed, err := r.ExecutionOpen(ctx, unresolved.Seq, "2")
	must(t, err)
	if closed {
		t.Fatal("start gate still open")
	}
	_, err = r.RecordSuppressedStart(ctx, proven)
	must(t, err)
	late := registeredStopReceipt(t, r, 5)
	if err = r.ApplyControl(ctx, late, "AUTHORIZED", false, "forged", "fake"); err == nil {
		t.Fatal("late command gained local authorization")
	}
	next, err := r.RegisteredCandidates(ctx, 1, 0, 20)
	must(t, err)
	if len(next) != 0 {
		t.Fatal(next)
	}
	must(t, r.Close())
	r = openFixture(t, path)
	must(t, r.RecoverExecutions(ctx))
	frozen, err := r.HasUncertainExecution(ctx)
	must(t, err)
	if !frozen {
		t.Fatal("uncertain volume unfrozen")
	}
	x, err = r.Lookup(ctx, unresolved.Envelope.MessageID)
	must(t, err)
	if x.State != "UNCERTAIN" {
		t.Fatal(x.State)
	}
	_, body, sum, err := r.ExecutionEvidence(ctx, finished.Seq)
	must(t, err)
	if !bytes.Equal(oldBody, body) || !bytes.Equal(oldSHA, sum) {
		t.Fatal("prior T8 rewritten")
	}
	high, err := r.SafetyEvidenceBound(ctx)
	must(t, err)
	page, err := r.PendingSafetyEvidence(ctx, 0, high, 8)
	must(t, err)
	if len(page) != 3 {
		t.Fatal(page)
	}
	for i, v := range page {
		var e SafetyEvidence
		must(t, json.Unmarshal(v.Body, &e))
		want := "NEVER_STARTED"
		if i == 2 {
			want = "LINUX_GROUP_EXITED"
		}
		if e.Kind != want || !e.GateClosed || e.AttemptID == 2 || e.OriginalInstance != "inst" || e.VolumeID != r.VolumeID() {
			t.Fatal(e)
		}
	}
	t.Log("旧 T8 回执、三项独立证据、无 PID 的 UNCERTAIN 及已知停止 Job 的迟到消息均核对通过")
}

const removeV5Fixture = `DROP TABLE journal_safety_reporting; DROP TABLE journal_safety_evidence; DROP TABLE journal_stop_targets; DROP TABLE journal_job_stops;
 DROP INDEX journal_receipt_attempt; ALTER TABLE journal_execution DROP COLUMN start_suppressed;`

func TestStage8V4MigrationKeepsResultsAndUncertainty(t *testing.T) {
	ctx := context.Background()
	p := filepath.Join(t.TempDir(), "previous-v4.sqlite")
	r := openFixture(t, p)
	completed := registeredStopReceipt(t, r, 1)
	frozen := registeredStopReceipt(t, r, 2)
	for _, x := range []Receipt{completed, frozen} {
		launch := x.Envelope.MessageID
		must(t, r.ApplyControl(ctx, x, "AUTHORIZED", false, "start", launch))
		must(t, r.BeginExecution(ctx, x.Seq, launch, "inst", "work", 10, 1000, 500))
	}
	must(t, r.ExecutionStarted(ctx, completed.Seq, completed.Envelope.MessageID, 50, 11))
	must(t, r.FinishExecution(ctx, completed.Seq, completed.Envelope.MessageID, ExecutionResult{Outcome: "SUCCESS", EndedUS: 13, GroupStopped: true}))
	_, before, sum, err := r.ExecutionEvidence(ctx, completed.Seq)
	must(t, err)
	report := sha256.Sum256([]byte("previous T8"))
	must(t, r.ConfirmReport(ctx, completed.Seq, completed.Envelope.MessageID, sum, report[:], 20))
	must(t, r.RecoverExecutions(ctx))
	volume := r.VolumeID()
	_, err = r.db.Exec(removeV5Fixture + "PRAGMA user_version=4")
	must(t, err)
	must(t, r.Close())
	r = openFixture(t, p)
	var version int
	must(t, r.db.QueryRow("PRAGMA user_version").Scan(&version))
	if version != 6 || r.VolumeID() != volume {
		t.Fatal(version, r.VolumeID())
	}
	_, after, digest, err := r.ExecutionEvidence(ctx, completed.Seq)
	must(t, err)
	var accepted []byte
	must(t, r.db.QueryRow("SELECT report_digest FROM journal_reporting WHERE seq=?", completed.Seq).Scan(&accepted))
	x, err := r.Lookup(ctx, frozen.Envelope.MessageID)
	must(t, err)
	if !bytes.Equal(before, after) || !bytes.Equal(digest, sum) || !bytes.Equal(accepted, report[:]) || x.State != "UNCERTAIN" {
		t.Fatal(x.State)
	}
	high, err := r.SafetyEvidenceBound(ctx)
	must(t, err)
	if high != 0 {
		t.Fatal("migration invented safety evidence", high)
	}
}
