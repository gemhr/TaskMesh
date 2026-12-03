package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
)

type linuxStopAuthority struct{ pb.ExecutorControlClient }

func (linuxStopAuthority) AuthorizeStart(_ context.Context, r *pb.AuthorizeStartRequest, _ ...grpc.CallOption) (*pb.StartGrant, error) {
	return &pb.StartGrant{RequestId: r.RequestId, LaunchId: fmt.Sprintf("%032x", r.Receipt.AttemptId), RemainingMs: 5000}, nil
}

func stopLinuxReceipt(t *testing.T, r *journal.Receiver, attempt, job int64) journal.Receipt {
	t.Helper()
	id := fmt.Sprintf("execute-%d", attempt)
	env := generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: id, UnitID: attempt, AttemptID: attempt, ManifestID: job, ExecutorID: "stop-linux", Epoch: 1, Digest: strings.Repeat("e", 64)}
	body, err := json.Marshal(env)
	noStopErr(t, err)
	_, err = r.Receive(t.Context(), 1, journal.Input{MessageID: id, Body: body})
	noStopErr(t, err)
	x, err := r.Lookup(t.Context(), id)
	noStopErr(t, err)
	noStopErr(t, r.ApplyControl(t.Context(), x, "REGISTERED", false, "", ""))
	x.State = "REGISTERED"
	return x
}

func linuxIntent(attempt, job int64) *pb.ExecutionStopIntent {
	return &pb.ExecutionStopIntent{AttemptId: attempt, ExecutionUnitId: attempt, JobId: job, OriginalEpoch: 1, OriginalInstanceId: "linux-fixture",
		HistoricalLaunchId: fmt.Sprintf("%032x", attempt), StopRequestId: fmt.Sprintf("stop-%d", job), StopVersion: 1, Source: "OPERATOR",
		Reason: "controlled Linux stop", AcceptedAt: "2026-12-03T05:00:00.000000Z"}
}

func TestLinuxStopEvidenceSlots(t *testing.T) {
	for _, slots := range []int{1, 4, 8} {
		t.Run(fmt.Sprint(slots), func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			r, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, "journal.sqlite"), ExecutorID: "stop-linux"})
			noStopErr(t, err)
			defer r.Close()
			c := NewCommandControl(ctx, linuxStopAuthority{}, r, &pb.SessionIdentity{ExecutorId: "stop-linux", SessionEpoch: 1, VolumeId: r.VolumeID(), InstanceId: "linux-fixture"})
			before := runtime.NumGoroutine()
			rounds := max(3, 12/slots)
			sealByJob := map[int64]int64{}
			for round := 1; round <= rounds; round++ {
				job := int64(round)
				var launched []int64
				done := make(chan error, slots)
				for i := 0; i < slots; i++ {
					attempt := int64((round-1)*slots + i + 1)
					x := stopLinuxReceipt(t, r, attempt, job)
					launched = append(launched, attempt)
					script := "trap 'echo TERM >> signal.txt; exit 0' TERM; sleep 20 & echo $! > ready; wait"
					if (i+round)%2 == 0 {
						script = "trap '' TERM; sleep 20 & echo $! > ready; wait"
					}
					go func() {
						done <- c.executeWithRunner(ctx, dir, x, runSpec{executable: "/bin/sh", args: []string{"-c", script}, timeout: 7 * time.Second}, nil)
					}()
				}
				waitBy := time.Now().Add(4 * time.Second)
				for _, attempt := range launched {
					p := filepath.Join(dir, r.VolumeID(), fmt.Sprintf("%032x", attempt), "ready")
					for {
						if _, err = os.Stat(p); err == nil {
							break
						}
						if time.Now().After(waitBy) {
							t.Fatal(p, err)
						}
						time.Sleep(2 * time.Millisecond)
					}
				}
				sealByJob[job] = time.Now().UnixMicro()
				for _, attempt := range launched {
					noStopErr(t, c.applyStop(ctx, linuxIntent(attempt, job)))
				}
				for range slots {
					noStopErr(t, <-done)
				}
			}
			high, err := r.SafetyEvidenceBound(ctx)
			noStopErr(t, err)
			page, err := r.PendingSafetyEvidence(ctx, 0, high, 128)
			noStopErr(t, err)
			if len(page) != slots*rounds {
				t.Fatal(len(page), slots*rounds)
			}
			term, kill := 0, 0
			var lats []int64
			for _, x := range page {
				var e journal.SafetyEvidence
				noStopErr(t, json.Unmarshal(x.Body, &e))
				if e.Observation == nil || e.Kind != "LINUX_GROUP_EXITED" || !e.Observation.GroupGone || !e.Observation.RootReaped {
					t.Fatal(e)
				}
				if e.Observation.TermSent {
					term++
				}
				if e.Observation.KillSent {
					kill++
				}
				if err := unix.Kill(-e.Observation.PID, 0); err != unix.ESRCH {
					t.Fatal(e.Observation.PID, err)
				}
				lats = append(lats, e.Observation.ObservedUS-sealByJob[e.JobID])
			}
			var active int
			c.activeExecution.Range(func(_, _ any) bool { active++; return true })
			if active != 0 || term != len(page) || kill == 0 {
				t.Fatal(active, term, kill)
			}
			slices.Sort(lats)
			t.Logf("slots=%d observed_starts=%d TERM=%d KILL=%d stop_to_group_gone_p50_p95_p99_us=%v pending=%d active=%d goroutine_delta=%d",
				slots, len(page), term, kill, []int64{lats[len(lats)*50/100-1], lats[len(lats)*95/100-1], lats[len(lats)*99/100-1]}, len(page), active, runtime.NumGoroutine()-before)
		})
	}
}

func TestLinuxStopEvidenceCrashWindows(t *testing.T) {
	for _, phase := range []string{"sealed_before_cancel", "exit_before_evidence", "evidence_committed"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			p := filepath.Join(dir, "journal.sqlite")
			r, err := journal.OpenReceiver(t.Context(), journal.Config{Path: p, ExecutorID: "stop-linux"})
			noStopErr(t, err)
			x := stopLinuxReceipt(t, r, 1, 1)
			noStopErr(t, r.Close())
			binary, err := os.Executable()
			noStopErr(t, err)
			probe := exec.Command(binary, "-test.run=^TestLinuxStopEvidenceCrashHelper$")
			probe.Env = []string{"TASKMESH_STOP_PROBE=" + phase, "TASKMESH_STOP_DIR=" + dir}
			noStopErr(t, probe.Start())
			defer func() { _ = probe.Process.Kill(); _ = probe.Wait() }()
			cut := filepath.Join(dir, "cut")
			until := time.Now().Add(6 * time.Second)
			var actual []byte
			for {
				actual, err = os.ReadFile(cut)
				if err == nil {
					break
				}
				if time.Now().After(until) {
					t.Fatal(phase, err)
				}
				time.Sleep(5 * time.Millisecond)
			}
			noStopErr(t, probe.Process.Kill())
			if err = probe.Wait(); err == nil {
				t.Fatal("expected SIGKILL")
			}
			r, err = journal.OpenReceiver(t.Context(), journal.Config{Path: p, ExecutorID: "stop-linux"})
			noStopErr(t, err)
			defer r.Close()
			noStopErr(t, r.RecoverExecutions(t.Context()))
			z, err := r.Lookup(t.Context(), x.Envelope.MessageID)
			noStopErr(t, err)
			sealed, err := r.JobStopped(t.Context(), 1)
			noStopErr(t, err)
			high, err := r.SafetyEvidenceBound(t.Context())
			noStopErr(t, err)
			pending, err := r.PendingSafetyEvidence(t.Context(), 0, high, 4)
			noStopErr(t, err)
			if phase == "evidence_committed" {
				if z.State != "REPORT_PENDING" || len(pending) != 1 || sealed {
					t.Fatal(z.State, len(pending), sealed)
				}
			} else if z.State != "UNCERTAIN" || len(pending) != 0 || sealed != (phase == "sealed_before_cancel") {
				t.Fatal(z.State, len(pending), sealed)
			}
			if phase == "sealed_before_cancel" {
				var pid int
				if _, err = fmt.Sscan(string(actual), &pid); err != nil {
					t.Fatal(err)
				}
				if err = unix.Kill(-pid, 0); err != nil {
					t.Fatal("orphan lost before observation", pid, err)
				}
				// 只清理夹具刚产生并独立核对的进程组。
				noStopErr(t, unix.Kill(-pid, unix.SIGKILL))
			}
			t.Logf("phase=%s real_helper_SIGKILL_pid=%d observed=%s sealed=%v journal=%s evidence_pending=%d", phase, probe.Process.Pid, actual, sealed, z.State, len(pending))
		})
	}
}

func TestLinuxStopEvidenceCrashHelper(t *testing.T) {
	phase, dir := os.Getenv("TASKMESH_STOP_PROBE"), os.Getenv("TASKMESH_STOP_DIR")
	if phase == "" {
		t.Skip("subprocess only")
	}
	ctx := context.Background()
	r, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, "journal.sqlite"), ExecutorID: "stop-linux"})
	noStopErr(t, err)
	x, err := r.Lookup(ctx, "execute-1")
	noStopErr(t, err)
	launch := fmt.Sprintf("%032x", 1)
	noStopErr(t, r.ApplyControl(ctx, x, "AUTHORIZED", false, "start", launch))
	noStopErr(t, r.BeginExecution(ctx, x.Seq, launch, "linux-fixture", dir, time.Now().UnixMicro(), 10000, 5000))
	var observed journal.ProcessObservation
	args := []string{"-c", "echo exited >> effect"}
	if phase == "sealed_before_cancel" {
		args = []string{"-c", "echo alive >> effect; exec sleep 40"}
	}
	result := runExternalObserved(ctx, runSpec{executable: "/bin/sh", args: args, timeout: 15 * time.Second}, dir, launch, func(cmd *exec.Cmd) error { return cmd.Start() },
		func(pid int) error {
			noStopErr(t, r.ExecutionStarted(ctx, x.Seq, launch, pid, time.Now().UnixMicro()))
			if phase == "sealed_before_cancel" {
				intent := linuxIntent(1, 1)
				noStopErr(t, r.ApplyStop(ctx, journal.StopIntent{JobID: 1, AttemptID: 1, UnitID: 1, Epoch: 1, Version: 1, Instance: "linux-fixture", Launch: launch,
					Source: intent.Source, Request: intent.StopRequestId, Reason: intent.Reason, AcceptedAt: intent.AcceptedAt}, time.Now().UnixMicro()))
				noStopErr(t, os.WriteFile(filepath.Join(dir, "cut"), []byte(fmt.Sprint(pid)), 0600))
				time.Sleep(time.Minute)
			}
			return nil
		}, func(reason string) error { return r.CloseExecutionGate(ctx, x.Seq, launch, reason) }, &observed)
	if !observed.RootReaped || !observed.GroupGone {
		t.Fatal(observed)
	}
	if phase == "evidence_committed" {
		result.EndedUS = time.Now().UnixMicro()
		noStopErr(t, r.FinishObservedExecution(ctx, x.Seq, launch, result, observed))
	}
	noStopErr(t, os.WriteFile(filepath.Join(dir, "cut"), []byte("root reaped, group absent"), 0600))
	time.Sleep(time.Minute)
}
