package journal

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func TestExecutionClaimAndRecovery(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "journal.sqlite")
	r := openFixture(t, path)
	for _, id := range []int64{1, 2, 3} {
		in := fixture(id, 1)
		_, err := r.Receive(ctx, 1, in)
		must(t, err)
		x, err := r.Lookup(ctx, in.MessageID)
		must(t, err)
		must(t, r.ApplyControl(ctx, x, "REGISTERED", false, "", ""))
		x, err = r.Lookup(ctx, in.MessageID)
		must(t, err)
		must(t, r.ApplyControl(ctx, x, "AUTHORIZED", false, "req", in.MessageID))
	}
	var wins atomic.Int32
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			err := r.BeginExecution(ctx, 1, fixture(1, 1).MessageID, "instance", "/work", 1, 1000, 4000)
			if err == nil {
				wins.Add(1)
			} else if !errors.Is(err, ErrExecutionChanged) {
				t.Error(err)
			}
		})
	}
	workers.Wait()
	if wins.Load() != 1 {
		t.Fatal(wins.Load())
	}
	launchTwo := fixture(2, 1).MessageID
	must(t, r.BeginExecution(ctx, 2, launchTwo, "instance", "/work", 1, 1000, 4000))
	must(t, r.ExecutionStarted(ctx, 2, launchTwo, 11, 2))
	_, err := r.db.Exec(`CREATE TRIGGER fixture_reject_result BEFORE UPDATE OF result ON journal_execution
	WHEN OLD.seq=2 BEGIN SELECT RAISE(ABORT,'fixture result write failure'); END`)
	must(t, err)
	if err = r.FinishExecution(ctx, 2, launchTwo, ExecutionResult{Outcome: "SUCCESS", EndedUS: 3, GroupStopped: true}); err == nil {
		t.Fatal("expected injected failure")
	}
	launchThree := fixture(3, 1).MessageID
	must(t, r.BeginExecution(ctx, 3, launchThree, "instance", "/work", 1, 1000, 4000))
	must(t, r.ExecutionStarted(ctx, 3, launchThree, 12, 2))
	must(t, r.FinishExecution(ctx, 3, launchThree, ExecutionResult{Outcome: "SUCCESS", EndedUS: 3, GroupStopped: true}))
	must(t, r.Close())
	r = openFixture(t, path)
	defer r.Close()
	must(t, r.RecoverExecutions(ctx))
	uncertain, err := r.UncertainExecutions(ctx, 0, 4)
	must(t, err)
	persisted, err := r.PendingResults(ctx, 0, 4)
	must(t, err)
	if len(uncertain) != 2 || len(persisted) != 1 || persisted[0].Seq != 3 {
		t.Fatal(uncertain, persisted)
	}
}

func TestWP2JournalExecutionMigration(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "v2.sqlite")
	db, err := openDB(ctx, path, 100)
	must(t, err)
	_, err = db.Exec(schemaV1 + schemaV2)
	must(t, err)
	const v = "0123456789abcdef0123456789abcdef"
	_, err = db.Exec("INSERT INTO journal_identity VALUES (1,'node-a',?)", v)
	must(t, err)
	input := fixture(1, 1)
	e, err := decode(input)
	must(t, err)
	tx, err := db.Begin()
	must(t, err)
	_, err = storeReceipt(ctx, tx, 1, e, input.Body, &BatchStats{})
	must(t, err)
	_, err = tx.Exec("UPDATE journal_receipts SET state='AUTHORIZED' WHERE seq=1")
	must(t, err)
	_, err = tx.Exec("INSERT INTO journal_control(seq,request_id,launch_id) VALUES (1,'original','launch')")
	must(t, err)
	must(t, tx.Commit())
	must(t, db.Close())
	for range 2 {
		r := openFixture(t, path)
		if r.VolumeID() != v {
			t.Fatal(r.VolumeID())
		}
		receipt, err := r.Lookup(ctx, input.MessageID)
		must(t, err)
		request, launch, err := r.StartIdentity(ctx, receipt.Seq)
		must(t, err)
		if receipt.State != "AUTHORIZED" || request != "original" || launch != "launch" || string(receipt.Body) != string(input.Body) {
			t.Fatal(receipt, request, launch)
		}
		must(t, r.Close())
	}
}
