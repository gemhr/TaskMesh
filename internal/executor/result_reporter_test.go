package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type reporterFixture struct {
	pb.ExecutorControlClient
	cancelReport func(context.Context) (*pb.ReportExecutionReceipt, error)
	report       func(*pb.ReportExecutionRequest) (*pb.ReportExecutionReceipt, error)
}

func (f reporterFixture) ReportExecution(ctx context.Context, r *pb.ReportExecutionRequest, _ ...grpc.CallOption) (*pb.ReportExecutionReceipt, error) {
	if f.cancelReport != nil {
		return f.cancelReport(ctx)
	}
	return f.report(r)
}

func TestReporterConfirmationGuard(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "reporter.sqlite")
	store, err := journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: "test-reporter"})
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(err)
	defer store.Close()
	fixture := func(id int64) {
		envelope := generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: fmt.Sprintf("execute-%d", id), UnitID: id, AttemptID: id,
			ExecutorID: store.ExecutorID(), Epoch: 1, ManifestID: 1, Digest: strings.Repeat("b", 64)}
		raw, err := json.Marshal(envelope)
		must(err)
		_, err = store.Receive(ctx, 1, journal.Input{MessageID: envelope.MessageID, Body: raw})
		must(err)
		x, err := store.Lookup(ctx, envelope.MessageID)
		must(err)
		must(store.ApplyControl(ctx, x, "REGISTERED", false, "", ""))
		x.State = "REGISTERED"
		launch := fmt.Sprintf("%032x", id)
		must(store.ApplyControl(ctx, x, "AUTHORIZED", false, "fixture", launch))
		must(store.BeginExecution(ctx, x.Seq, launch, strings.Repeat("a", 32), "/fixture", 1, 1000, 4000))
		must(store.ExecutionStarted(ctx, x.Seq, launch, 42, 2))
		must(store.FinishExecution(ctx, x.Seq, launch, journal.ExecutionResult{Outcome: "SUCCESS", EndedUS: 3, GroupStopped: true}))
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	for index, mode := range []string{"attempt", "seq", "digest", "conclusion", "conflict", "lost_response", "local_abort"} {
		t.Run(mode, func(t *testing.T) {
			id := int64(index + 1)
			fixture(id)
			persisted := []byte(nil)
			calls := 0
			rpc := reporterFixture{report: func(r *pb.ReportExecutionRequest) (*pb.ReportExecutionReceipt, error) {
				calls++
				sha, err := result.Digest(r.Report)
				must(err)
				if !bytes.Equal(sha[:], r.ReportSha256) {
					t.Fatal("wrong request")
				}
				if calls == 1 {
					persisted = append([]byte(nil), r.ReportSha256...)
				} else if !bytes.Equal(persisted, r.ReportSha256) {
					t.Fatal("changed report identity")
				}
				v := &pb.ReportExecutionReceipt{AttemptId: r.Report.AttemptId, ReportSeq: 1, ReportSha256: r.ReportSha256, Conclusion: "FINISHED", Replayed: calls > 1}
				if calls > 1 {
					return v, nil
				}
				switch mode {
				case "attempt":
					v.AttemptId++
				case "seq":
					v.ReportSeq++
				case "digest":
					v.ReportSha256 = make([]byte, sha256.Size)
				case "conclusion":
					v.Conclusion = ""
				case "conflict":
					return nil, status.Error(codes.AlreadyExists, "conflict")
				case "lost_response":
					return nil, status.Error(codes.DeadlineExceeded, "fixture committed without reply")
				}
				return v, nil
			}}
			observer, err := sql.Open("sqlite", path)
			must(err)
			defer observer.Close()
			if mode == "local_abort" {
				_, err = observer.Exec(`CREATE TRIGGER reject_ack BEFORE UPDATE OF state ON journal_receipts
     WHEN NEW.state='DONE' BEGIN SELECT RAISE(ABORT,'fixture'); END`)
				must(err)
			}
			manager := NewCommandControl(ctx, rpc, store, &pb.SessionIdentity{ExecutorId: store.ExecutorID(), VolumeId: store.VolumeID(), SessionEpoch: 1})
			stats := &reporterStats{}
			manager.reportOne(ctx, journal.ReportCandidate{Seq: id}, stats, log, func() { t.Fatal("unexpected revoke") })
			x, err := store.Lookup(ctx, fmt.Sprintf("execute-%d", id))
			must(err)
			if x.State != "REPORT_PENDING" || stats.confirmed.Load() != 0 {
				t.Fatal(x.State)
			}
			if mode == "local_abort" {
				_, err = observer.Exec("DROP TRIGGER reject_ack")
				must(err)
			}
			if mode == "conflict" {
				next, err := store.DueReports(ctx, 0, 100, time.Now().Add(time.Hour).UnixMicro(), journal.MaxBatch)
				must(err)
				for _, r := range next {
					if r.Seq == id {
						t.Fatal("isolated result was rescanned")
					}
				}
				return
			}
			manager.reportOne(ctx, journal.ReportCandidate{Seq: id, Failures: 1}, stats, log, func() { t.Fatal("unexpected revoke") })
			x, err = store.Lookup(ctx, fmt.Sprintf("execute-%d", id))
			must(err)
			if x.State != "DONE" || stats.confirmed.Load() != 1 || stats.replays.Load() != 1 {
				t.Fatal(x.State)
			}
		})
	}
	t.Run("shutdown_keeps_unconfirmed", func(t *testing.T) {
		const id = 8
		fixture(id)
		work, cancel := context.WithCancel(ctx)
		started := make(chan struct{})
		rpc := reporterFixture{cancelReport: func(call context.Context) (*pb.ReportExecutionReceipt, error) {
			close(started)
			<-call.Done()
			return nil, call.Err()
		}}
		manager := NewCommandControl(ctx, rpc, store, &pb.SessionIdentity{ExecutorId: store.ExecutorID(), VolumeId: store.VolumeID(), SessionEpoch: 1})
		done := make(chan struct{})
		go func() { defer close(done); manager.reportResults(work, 1, &reporterStats{}, log, func() {}) }()
		defer func() { cancel(); <-done }()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("reporter did not start")
		}
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("reporter did not stop")
		}
		x, err := store.Lookup(ctx, fmt.Sprintf("execute-%d", id))
		must(err)
		if x.State != "REPORT_PENDING" {
			t.Fatal(x.State)
		}
	})
}
