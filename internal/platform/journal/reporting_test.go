package journal

import (
	"context"
	"crypto/sha256"
	"path/filepath"
	"testing"
)

func TestReportV3ReopenAndConditionalConfirmation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "existing-v3.sqlite")
	r := openFixture(t, path)
	input := fixture(1, 1)
	_, err := r.Receive(ctx, 1, input)
	must(t, err)
	x, err := r.Lookup(ctx, input.MessageID)
	must(t, err)
	volume := r.VolumeID()
	must(t, r.ApplyControl(ctx, x, "REGISTERED", false, "", ""))
	x.State = "REGISTERED"
	must(t, r.ApplyControl(ctx, x, "AUTHORIZED", false, "req", "launch"))
	must(t, r.BeginExecution(ctx, x.Seq, "launch", "instance", "/work", 1, 1000, 4000))
	must(t, r.ExecutionStarted(ctx, x.Seq, "launch", 10, 2))
	must(t, r.FinishExecution(ctx, x.Seq, "launch", ExecutionResult{Outcome: "SUCCESS", EndedUS: 3, GroupStopped: true}))
	_, err = r.db.Exec(removeV5Fixture + "DROP TABLE journal_reporting; PRAGMA user_version=3")
	must(t, err)
	must(t, r.Close())
	r = openFixture(t, path)
	defer r.Close()
	if r.VolumeID() != volume {
		t.Fatal(r.VolumeID())
	}
	launch, raw, digest, err := r.ExecutionEvidence(ctx, x.Seq)
	must(t, err)
	sum := sha256.Sum256([]byte("v1 report"))
	wrong := sha256.Sum256([]byte("other result"))
	if err = r.ConfirmReport(ctx, x.Seq, launch, wrong[:], sum[:], 10); err == nil {
		t.Fatal("wrong local digest allowed")
	}
	must(t, r.DeferReport(ctx, x.Seq, 20, "fixture retry", false))
	page, err := r.DueReports(ctx, 0, x.Seq, 19, 4)
	must(t, err)
	if len(page) != 0 {
		t.Fatal(page)
	}
	page, err = r.DueReports(ctx, 0, x.Seq, 20, 4)
	must(t, err)
	if len(page) != 1 || page[0].Failures != 1 {
		t.Fatal(page)
	}
	must(t, r.ConfirmReport(ctx, x.Seq, launch, digest, sum[:], 22))
	must(t, r.ConfirmReport(ctx, x.Seq, launch, digest, sum[:], 23))
	if err = r.ConfirmReport(ctx, x.Seq, launch, digest, wrong[:], 24); err == nil {
		t.Fatal("overwrite accepted receipt")
	}
	must(t, r.NoteExecutionReconciled(ctx, x.Seq, launch))
	allowed, err := r.HistoricalAck(ctx, x.Envelope.MessageID)
	must(t, err)
	if !allowed {
		t.Fatal("old DONE message cannot be acked after authoritative reconciliation")
	}
	_, retained, retainedDigest, err := r.ExecutionEvidence(ctx, x.Seq)
	must(t, err)
	if string(raw) != string(retained) || string(digest) != string(retainedDigest) {
		t.Fatal("original result changed")
	}
}

func TestReportSweepExcludesNewTailAndRevisitsOlderDue(t *testing.T) {
	ctx := context.Background()
	r := openFixture(t, filepath.Join(t.TempDir(), "sweep.sqlite"))
	defer r.Close()
	pending := func(id int64) int64 {
		in := fixture(id, 1)
		_, err := r.Receive(ctx, 1, in)
		must(t, err)
		x, err := r.Lookup(ctx, in.MessageID)
		must(t, err)
		must(t, r.ApplyControl(ctx, x, "REGISTERED", false, "", ""))
		x.State = "REGISTERED"
		must(t, r.ApplyControl(ctx, x, "AUTHORIZED", false, "rq", in.MessageID))
		must(t, r.BeginExecution(ctx, x.Seq, in.MessageID, "inst", "work", 1, 100, 90))
		must(t, r.ExecutionStarted(ctx, x.Seq, in.MessageID, 10, 2))
		must(t, r.FinishExecution(ctx, x.Seq, in.MessageID, ExecutionResult{Outcome: "SUCCESS", EndedUS: 3, GroupStopped: true}))
		return x.Seq
	}
	blocked, older, current := pending(1), pending(2), pending(3)
	must(t, r.DeferReport(ctx, blocked, 10, "fixture blocked", true))
	must(t, r.DeferReport(ctx, older, 20, "fixture deferred", false))
	bound, err := r.ReportScanBound(ctx)
	must(t, err)
	newTail := pending(4)
	page, err := r.DueReports(ctx, 0, bound, 10, 2)
	must(t, err)
	if len(page) != 1 || page[0].Seq != current {
		t.Fatal(page)
	}
	tail, err := r.DueReports(ctx, current, bound, 30, 2)
	must(t, err)
	if len(tail) != 0 {
		t.Fatal(tail)
	}
	next, err := r.ReportScanBound(ctx)
	must(t, err)
	page, err = r.DueReports(ctx, 0, next, 30, 4)
	must(t, err)
	if len(page) != 3 || page[0].Seq != older || page[2].Seq != newTail {
		t.Fatal(page)
	}
}
