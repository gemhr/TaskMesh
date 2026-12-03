package journal

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"
)

func TestSafetyV5MigrationAndIndependentReceipts(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "v5.sqlite")
	r := openFixture(t, path)
	x := registeredStopReceipt(t, r, 1)
	must(t, r.ApplyControl(ctx, x, "AUTHORIZED", false, "request", "launch"))
	must(t, r.ApplyStop(ctx, testStop(1, "launch"), 100))
	before, err := r.SafetyEvidenceForReport(ctx, x.Seq)
	must(t, err)
	_, err = r.db.Exec("DROP TABLE journal_safety_reporting; PRAGMA user_version=5")
	must(t, err)
	must(t, r.Close())
	r = openFixture(t, path)
	must(t, r.DeferSafetyEvidence(ctx, x.Seq, 300, "example retry", false))
	notDue, err := r.DueSafetyEvidence(ctx, 0, x.Seq, 299, 1)
	must(t, err)
	if len(notDue) != 0 {
		t.Fatal(notDue)
	}
	got, err := r.SafetyEvidenceForReport(ctx, x.Seq)
	must(t, err)
	if got.ID != before.ID || !bytes.Equal(before.Body, got.Body) || !bytes.Equal(before.Digest, got.Digest) {
		t.Fatal(got)
	}
	if err = r.ConfirmSafetyEvidence(ctx, x.Seq, "wrong", got.Digest, "SAFE", 301); !errors.Is(err, ErrStopConflict) {
		t.Fatal(err)
	}
	must(t, r.ConfirmSafetyEvidence(ctx, x.Seq, got.ID, got.Digest, "SAFE", 302))
	must(t, r.ConfirmSafetyEvidence(ctx, x.Seq, got.ID, got.Digest, "SAFE", 303))
	if err = r.ConfirmSafetyEvidence(ctx, x.Seq, got.ID, got.Digest, "RESOURCE_PENDING", 304); !errors.Is(err, ErrStopConflict) {
		t.Fatal(err)
	}
	var stamp, reportCount int
	must(t, r.db.QueryRow("SELECT acknowledged_us FROM journal_safety_reporting WHERE seq=?", x.Seq).Scan(&stamp))
	must(t, r.db.QueryRow("SELECT count(*) FROM journal_reporting").Scan(&reportCount))
	if stamp != 302 || reportCount != 0 {
		t.Fatal(stamp, reportCount)
	}
	pending, err := r.SafetyBacklog(ctx)
	must(t, err)
	if pending != 0 {
		t.Fatal(pending)
	}
}
