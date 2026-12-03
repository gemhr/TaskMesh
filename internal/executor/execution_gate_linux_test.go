package executor

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type gateFixture struct {
	pb.ExecutorControlClient
	calls  int
	second func(*pb.StartGrant) error
}

func (c *gateFixture) AuthorizeStart(_ context.Context, r *pb.AuthorizeStartRequest, _ ...grpc.CallOption) (*pb.StartGrant, error) {
	c.calls++
	grant := &pb.StartGrant{RequestId: r.RequestId, LaunchId: strings.Repeat("a", 32), RemainingMs: 5000}
	if c.calls == 2 {
		if err := c.second(grant); err != nil {
			return nil, err
		}
	}
	return grant, nil
}

func TestExecutionGateRejectsInvalidatedAuthorization(t *testing.T) {
	for _, mode := range []string{"center_stop", "grant_expired", "authority_lost", "first_grant_expired", "local_stop", "intent_write_aborted", "result_write_aborted"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			authority, revoke := context.WithCancel(ctx)
			defer revoke()
			dir := t.TempDir()
			path := filepath.Join(dir, "journal.sqlite")
			local, err := journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: "node"})
			if err != nil {
				t.Fatal(err)
			}
			defer local.Close()
			env := generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: "execute-1", UnitID: 1, AttemptID: 1, ExecutorID: "node", Epoch: 1, ManifestID: 1, Digest: strings.Repeat("b", 64)}
			raw, err := json.Marshal(env)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = local.Receive(ctx, 1, journal.Input{MessageID: env.MessageID, Body: raw}); err != nil {
				t.Fatal(err)
			}
			r, err := local.Lookup(ctx, env.MessageID)
			if err != nil {
				t.Fatal(err)
			}
			if err = local.ApplyControl(ctx, r, "REGISTERED", false, "", ""); err != nil {
				t.Fatal(err)
			}
			r.State = "REGISTERED"
			client := &gateFixture{second: func(grant *pb.StartGrant) error {
				switch mode {
				case "center_stop":
					return status.Error(codes.FailedPrecondition, "fixture recorded job stop")
				case "grant_expired":
					grant.RemainingMs = 1
					time.Sleep(4 * time.Millisecond)
				case "authority_lost":
					revoke()
				}
				return nil
			}}
			control := NewCommandControl(authority, client, local, &pb.SessionIdentity{ExecutorId: "node", VolumeId: local.VolumeID(), SessionEpoch: 1, InstanceId: "test"})
			var runner executionRunner
			if mode == "first_grant_expired" || mode == "local_stop" {
				runner = func(ctx context.Context, spec runSpec, dir, launch string, start func(func() error) error, running func(int) error, stop func(string) error) journal.ExecutionResult {
					if mode == "local_stop" {
						if err := stop("test local stop"); err != nil {
							t.Fatal(err)
						}
					} else {
						time.Sleep(5100 * time.Millisecond)
					}
					return runExternal(ctx, spec, dir, launch, func(cmd *exec.Cmd) error { return start(cmd.Start) }, running, stop)
				}
			}
			if mode == "intent_write_aborted" || mode == "result_write_aborted" {
				db, err := sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if mode == "intent_write_aborted" {
					_, err = db.ExecContext(ctx, `CREATE TRIGGER reject_intent BEFORE INSERT ON journal_execution
						BEGIN SELECT RAISE(ABORT, 'WP4 injected intent rejection'); END`)
					if err != nil {
						t.Fatal(err)
					}
					spec := runSpec{"/bin/sh", []string{"-c", "echo executed >> effect"}, time.Second}
					if err = control.executeWithRunner(ctx, dir, r, spec, nil); err == nil || !strings.Contains(err.Error(), "WP4 injected intent rejection") {
						t.Fatal(err)
					}
					launch := strings.Repeat("a", 32)
					workDir := filepath.Join(dir, local.VolumeID(), launch)
					if _, err = os.Stat(workDir); !os.IsNotExist(err) {
						t.Fatal("failed intent created work directory", err)
					}
					if _, err = db.ExecContext(ctx, "DROP TRIGGER reject_intent"); err != nil {
						t.Fatal(err)
					}
					candidates, err := local.RegisteredCandidates(ctx, 1, 0, 1)
					if err != nil || len(candidates) != 1 || candidates[0].State != "AUTHORIZED" {
						t.Fatal(candidates, err)
					}
					if err = control.executeWithRunner(ctx, dir, candidates[0], spec, nil); err != nil {
						t.Fatal(err)
					}
					effect, err := os.ReadFile(filepath.Join(workDir, "effect"))
					if err != nil || string(effect) != "executed\n" || client.calls != 3 {
						t.Fatal(string(effect), client.calls, err)
					}
					t.Logf("SQLite rejected launch intent; the same launch=%s retried with effects=1", launch)
					return
				}
				_, err = db.ExecContext(ctx, `CREATE TRIGGER reject_result BEFORE UPDATE OF result ON journal_execution
					BEGIN SELECT RAISE(ABORT, 'WP4 injected result rejection'); END`)
				if err != nil {
					t.Fatal(err)
				}
				err = control.executeWithRunner(ctx, dir, r, runSpec{"/bin/sh", []string{"-c", "echo executed >> effect"}, time.Second}, nil)
				if !errors.Is(err, errHoldExecution) || !strings.Contains(err.Error(), "WP4 injected result rejection") {
					t.Fatal(err)
				}
				if err := local.Close(); err != nil {
					t.Fatal(err)
				}
				reopened, err := journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: "node"})
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Close()
				for range 2 {
					if err = reopened.RecoverExecutions(ctx); err != nil {
						t.Fatal(err)
					}
				}
				got, err := reopened.Lookup(ctx, env.MessageID)
				if err != nil || got.State != "UNCERTAIN" {
					t.Fatal(got, err)
				}
				launch, body, digest, err := reopened.ExecutionEvidence(ctx, r.Seq)
				if err != nil || launch != strings.Repeat("a", 32) || len(body) != 0 || len(digest) != 0 {
					t.Fatal(launch, body, digest, err)
				}
				frozen, err := reopened.HasUncertainExecution(ctx)
				if err != nil || !frozen {
					t.Fatal(frozen, err)
				}
				effect, err := os.ReadFile(filepath.Join(dir, reopened.VolumeID(), launch, "effect"))
				if err != nil || string(effect) != "executed\n" || client.calls != 2 {
					t.Fatal(string(effect), client.calls, err)
				}
				t.Logf("SQLite rejected result write: launch=%s state=%s frozen=%v effects=1 result_bytes=%d", launch, got.State, frozen, len(body))
				return
			}
			if err = control.executeWithRunner(ctx, dir, r, runSpec{"/bin/sh", []string{"-c", "touch should-not-run"}, time.Second}, runner); err != nil {
				t.Fatal(err)
			}
			if client.calls != 2 {
				t.Fatal(client.calls)
			}
			rows, err := local.PendingResults(ctx, 0, 4)
			if err != nil || len(rows) != 1 {
				t.Fatal(rows, err)
			}
			launch, body, _, err := local.ExecutionEvidence(ctx, r.Seq)
			if err != nil {
				t.Fatal(err)
			}
			var result journal.ExecutionResult
			if err = json.Unmarshal(body, &result); err != nil || result.Outcome != "START_FAILED" {
				t.Fatal(result, err)
			}
			_, err = os.Stat(filepath.Join(dir, local.VolumeID(), launch, "should-not-run"))
			if !os.IsNotExist(err) {
				t.Fatal(err)
			}
		})
	}
}
