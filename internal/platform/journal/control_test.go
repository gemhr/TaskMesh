package journal

import (
	"context"
	"path/filepath"
	"testing"
)

func TestStage5ControlMigrationPreservesReceipt(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stage5.sqlite")
	legacy, err := openDB(ctx, path, 100)
	must(t, err)
	_, err = legacy.Exec(schemaV1 + "PRAGMA user_version=1;")
	must(t, err)
	const volume = "0123456789abcdef0123456789abcdef"
	_, err = legacy.Exec("INSERT INTO journal_identity VALUES (1,?,?)", "node-a", volume)
	must(t, err)
	tx, err := legacy.Begin()
	must(t, err)
	in := fixture(31, 1)
	decoded, err := decode(in)
	must(t, err)
	_, err = storeReceipt(ctx, tx, 1, decoded, in.Body, &BatchStats{})
	must(t, err)
	_, err = tx.Exec("INSERT INTO journal_conflicts SELECT message_id,digest,stored_us FROM journal_receipts")
	must(t, err)
	must(t, tx.Commit())
	must(t, legacy.Close())
	cfg := Config{Path: path, ExecutorID: "node-a"}
	r, err := OpenReceiver(ctx, cfg)
	must(t, err)
	rows, err := r.ScanControl(ctx, 2, 0, 4)
	must(t, err)
	if len(rows) != 1 || r.VolumeID() != volume || rows[0].StoredAt.UnixMicro() <= 0 {
		t.Fatal(rows, r.VolumeID())
	}
	must(t, r.ApplyControl(ctx, rows[0], "VOID", true, "", ""))
	must(t, r.Close())
	r, err = OpenReceiver(ctx, cfg)
	must(t, err)
	defer r.Close()
	saved, err := r.Lookup(ctx, in.MessageID)
	must(t, err)
	allowed, err := r.HistoricalAck(ctx, in.MessageID)
	must(t, err)
	var n int
	must(t, r.db.QueryRow("SELECT count(*) FROM journal_conflicts").Scan(&n))
	if saved.State != "VOID" || string(saved.Body) != string(in.Body) || !allowed || n != 1 || r.VolumeID() != volume || saved.StoredAt != rows[0].StoredAt {
		t.Fatal(saved, allowed, n)
	}
}
