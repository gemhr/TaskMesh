package executor

import (
	"context"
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
)

type stopGateAuthority struct {
	pb.ExecutorControlClient
	calls   int
	onGrant func(int) error
}

func (g *stopGateAuthority) AuthorizeStart(_ context.Context, r *pb.AuthorizeStartRequest, _ ...grpc.CallOption) (*pb.StartGrant, error) {
	g.calls++
	if g.onGrant != nil {
		if err := g.onGrant(g.calls); err != nil {
			return nil, err
		}
	}
	return &pb.StartGrant{RequestId: r.RequestId, LaunchId: strings.Repeat("a", 32), RemainingMs: 5000}, nil
}

func TestStopGateUsesLiveLinuxStartBoundary(t *testing.T) {
	for _, mode := range []string{"grant_reply_pending", "sealed_after_intent", "started_before_pid"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			local, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, "journal.sqlite"), ExecutorID: "stop-gate"})
			noStopErr(t, err)
			defer local.Close()
			env := generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: "execute-1", UnitID: 1, AttemptID: 1, ExecutorID: "stop-gate", Epoch: 1, ManifestID: 1, Digest: strings.Repeat("b", 64)}
			body, err := json.Marshal(env)
			noStopErr(t, err)
			_, err = local.Receive(ctx, 1, journal.Input{MessageID: env.MessageID, Body: body})
			noStopErr(t, err)
			x, err := local.Lookup(ctx, env.MessageID)
			noStopErr(t, err)
			noStopErr(t, local.ApplyControl(ctx, x, "REGISTERED", false, "", ""))
			x.State = "REGISTERED"
			auth := &stopGateAuthority{}
			c := NewCommandControl(ctx, auth, local, &pb.SessionIdentity{ExecutorId: env.ExecutorID, VolumeId: local.VolumeID(), SessionEpoch: 1, InstanceId: "case-instance"})
			launch := strings.Repeat("a", 32)
			intent := &pb.ExecutionStopIntent{JobId: 1, ExecutionUnitId: 1, AttemptId: 1, OriginalEpoch: 1, OriginalInstanceId: "case-instance",
				HistoricalLaunchId: launch, StopRequestId: "fixture-stop", StopVersion: 1, Reason: "stop", Source: "OPERATOR", AcceptedAt: "2026-12-03T02:00:00.000000Z"}
			apply := func() error { return c.applyStop(ctx, intent) }
			auth.onGrant = func(n int) error {
				if mode == "grant_reply_pending" && n == 1 {
					return apply()
				}
				if mode == "sealed_after_intent" && n == 2 {
					return apply()
				}
				return nil
			}
			var runner executionRunner
			if mode == "started_before_pid" {
				runner = func(ctx context.Context, s runSpec, path, launch string, start func(func() error) error, running func(int) error, stop func(string) error) journal.ExecutionResult {
					return runExternal(ctx, s, path, launch, func(cmd *exec.Cmd) error { return start(cmd.Start) }, func(pid int) error {
						deadline := time.Now().Add(2 * time.Second)
						for time.Now().Before(deadline) {
							if _, e := os.Stat(filepath.Join(path, "effect")); e == nil {
								break
							}
							time.Sleep(time.Millisecond)
						}
						// Start and the script's effect are observed before the official PID write.
						noStopErr(t, apply())
						at, e := local.Lookup(t.Context(), env.MessageID)
						noStopErr(t, e)
						if at.State != "LAUNCH_INTENT" {
							t.Fatal(at.State)
						}
						return running(pid)
					}, stop)
				}
			}
			err = c.executeWithRunner(ctx, dir, x, runSpec{executable: "/bin/sh", args: []string{"-c", "printf '%s\\n' \"$TASKMESH_LAUNCH_ID\" >> effect; exec sleep 20"}, timeout: 3 * time.Second}, runner)
			if mode == "grant_reply_pending" && err == nil {
				t.Fatal("stale grant reply admitted")
			}
			if mode != "grant_reply_pending" {
				noStopErr(t, err)
			}
			saved, e := local.Lookup(ctx, env.MessageID)
			noStopErr(t, e)
			effect, e := os.ReadFile(filepath.Join(dir, local.VolumeID(), launch, "effect"))
			high, err := local.SafetyEvidenceBound(ctx)
			noStopErr(t, err)
			pending, err := local.PendingSafetyEvidence(ctx, 0, high, 4)
			noStopErr(t, err)
			if mode == "started_before_pid" {
				if e != nil || string(effect) != launch+"\n" || saved.State != "REPORT_PENDING" || len(pending) != 0 {
					t.Fatal(string(effect), e, saved.State, len(pending))
				}
				_, raw, _, err := local.ExecutionEvidence(ctx, saved.Seq)
				noStopErr(t, err)
				var result journal.ExecutionResult
				noStopErr(t, json.Unmarshal(raw, &result))
				if result.Outcome != "CANCELLED" || !result.GroupStopped {
					t.Fatal(result)
				}
			} else {
				if !errors.Is(e, os.ErrNotExist) || saved.State != "STOPPED_BEFORE_START" || len(pending) != 1 {
					t.Fatal(e, saved.State, len(pending))
				}
				var fact journal.SafetyEvidence
				noStopErr(t, json.Unmarshal(pending[0].Body, &fact))
				if fact.Kind != "NEVER_STARTED" || fact.Observation != nil {
					t.Fatal(fact)
				}
			}
			t.Logf("barrier=%s state=%s effect_bytes=%d evidence=%d", mode, saved.State, len(effect), len(pending))
		})
	}
}

func noStopErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
