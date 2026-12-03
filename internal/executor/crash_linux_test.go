package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
)

func TestLinuxCrashWindows(t *testing.T) {
	for _, phase := range []string{"F7", "F8", "F10"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			launch := strings.Repeat("a", 32)
			r, err := journal.OpenReceiver(t.Context(), journal.Config{Path: filepath.Join(dir, "journal.sqlite"), ExecutorID: "node"})
			if err != nil {
				t.Fatal(err)
			}
			e := generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: "execute-1", UnitID: 1, AttemptID: 1, ExecutorID: "node", Epoch: 1, ManifestID: 1, Digest: strings.Repeat("b", 64)}
			body, err := json.Marshal(e)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = r.Receive(t.Context(), 1, journal.Input{MessageID: e.MessageID, Body: body}); err != nil {
				t.Fatal(err)
			}
			x, err := r.Lookup(t.Context(), e.MessageID)
			if err != nil {
				t.Fatal(err)
			}
			if err = r.ApplyControl(t.Context(), x, "REGISTERED", false, "", ""); err != nil {
				t.Fatal(err)
			}
			x.State = "REGISTERED"
			if err = r.ApplyControl(t.Context(), x, "AUTHORIZED", false, "request", launch); err != nil {
				t.Fatal(err)
			}
			if err = r.Close(); err != nil {
				t.Fatal(err)
			}
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			process := exec.Command(executable, "-test.run=^TestLinuxCrashHelper$")
			process.Env = []string{"TM_CRASH_PHASE=" + phase, "TM_CRASH_DIR=" + dir}
			if err = process.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = process.Process.Kill(); _ = process.Wait() }()
			deadline := time.Now().Add(5 * time.Second)
			for {
				_, barrierErr := os.Stat(filepath.Join(dir, "barrier"))
				_, effectErr := os.Stat(filepath.Join(dir, "effect"))
				if barrierErr == nil && (phase == "F7" || effectErr == nil) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal(barrierErr, effectErr)
				}
				time.Sleep(10 * time.Millisecond)
			}
			if err = process.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			if err = process.Wait(); err == nil {
				t.Fatal("expected abrupt process exit")
			}
			r, err = journal.OpenReceiver(t.Context(), journal.Config{Path: filepath.Join(dir, "journal.sqlite"), ExecutorID: "node"})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if err = r.RecoverExecutions(t.Context()); err != nil {
				t.Fatal(err)
			}
			got, err := r.Lookup(t.Context(), e.MessageID)
			if err != nil || got.State != "UNCERTAIN" {
				t.Fatal(got, err)
			}
			gotLaunch, result, _, err := r.ExecutionEvidence(t.Context(), 1)
			if err != nil || gotLaunch != launch || len(result) != 0 {
				t.Fatal(gotLaunch, result, err)
			}
			effect, _ := os.ReadFile(filepath.Join(dir, "effect"))
			before := 0
			if phase != "F7" {
				before = 1
			}
			if strings.Count(string(effect), "effect") != before {
				t.Fatal(effect)
			}
			t.Logf("%s: SIGKILL pid=%d, launch=%s, state=%s, side effects=%d", phase, process.Process.Pid, gotLaunch, got.State, before)
		})
	}
}

func TestLinuxCrashHelper(t *testing.T) {
	phase, dir := os.Getenv("TM_CRASH_PHASE"), os.Getenv("TM_CRASH_DIR")
	if phase == "" {
		t.Skip("subprocess only")
	}
	ctx := context.Background()
	launch := strings.Repeat("a", 32)
	r, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, "journal.sqlite"), ExecutorID: "node"})
	if err != nil {
		t.Fatal(err)
	}
	if err = r.BeginExecution(ctx, 1, launch, "instance", dir, time.Now().UnixMicro(), 5000, 4000); err != nil {
		t.Fatal(err)
	}
	barrier := func() {
		if err := os.WriteFile(filepath.Join(dir, "barrier"), []byte(phase), 0600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Second)
		t.Fatal("expected parent SIGKILL")
	}
	if phase == "F7" {
		barrier()
		return
	}
	script := fmt.Sprintf("printf 'effect\\n' > effect")
	if phase == "F8" {
		script += "; sleep 1"
	}
	result := runExternal(ctx, runSpec{"/bin/sh", []string{"-c", script}, 5 * time.Second}, dir, launch,
		func(cmd *exec.Cmd) error { return cmd.Start() }, func(pid int) error {
			if phase == "F8" {
				barrier()
			}
			return r.ExecutionStarted(ctx, 1, launch, pid, time.Now().UnixMicro())
		}, func(string) error { return nil })
	if result.Outcome != "SUCCESS" {
		t.Fatal(result)
	}
	barrier()
}
