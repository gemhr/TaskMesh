package executor

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLinuxRunnerLifecycle(t *testing.T) {
	for _, tt := range []struct {
		name, script, outcome string
		exit                  int
		timeout, cancel       time.Duration
		truncated             bool
	}{
		{"success", "printf hello; printf diagnostic >&2", "SUCCESS", 0, time.Second, 0, false},
		{"nonzero", "exit 7", "EXIT_FAILED", 7, time.Second, 0, false},
		{"truncate", "head -c 1200000 /dev/zero", "SUCCESS", 0, 3 * time.Second, 0, true},
		{"timeout", "sleep 30 & wait", "TIMEOUT", -1, 150 * time.Millisecond, 0, false},
		{"cancel", "sleep 30 & wait", "CANCELLED", -1, 3 * time.Second, 150 * time.Millisecond, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			dir := t.TempDir()
			var timer *time.Timer
			if tt.cancel != 0 {
				timer = time.AfterFunc(tt.cancel, cancel)
				defer timer.Stop()
			}
			started := 0
			stop := ""
			result := runExternal(ctx, runSpec{"/bin/sh", []string{"-c", tt.script}, tt.timeout}, dir, "test-launch",
				func(c *exec.Cmd) error { return c.Start() }, func(pid int) error { started = pid; return nil }, func(reason string) error { stop = reason; return nil })
			if started <= 0 || result.Outcome != tt.outcome || result.ExitCode != tt.exit || result.Truncated != tt.truncated || !result.GroupStopped {
				t.Fatal(started, result)
			}
			if tt.timeout < time.Second || tt.cancel != 0 {
				if stop != tt.outcome {
					t.Fatal(stop)
				}
			}
			st, err := os.Stat(filepath.Join(dir, result.Stdout))
			if err != nil || st.Size() > maxExecutionOutput {
				t.Fatal(st, err)
			}
		})
	}
	dir := t.TempDir()
	attempted := false
	result := runExternal(context.Background(), runSpec{"/does-not-exist", nil, time.Second}, dir, "missing",
		func(c *exec.Cmd) error { return c.Start() }, func(int) error { attempted = true; return nil }, func(string) error { return nil })
	if attempted || result.Outcome != "START_FAILED" || !result.GroupStopped {
		t.Fatal(result)
	}
}

func TestLinuxRunnerCapacity(t *testing.T) {
	const n = 32
	for _, slots := range []int{1, 4} {
		t.Run(fmt.Sprint(slots), func(t *testing.T) {
			root := t.TempDir()
			in := make(chan int)
			var workers sync.WaitGroup
			var active, peak, results atomic.Int32
			start := time.Now()
			for range slots {
				workers.Go(func() {
					for index := range in {
						dir := filepath.Join(root, fmt.Sprint(index))
						if err := os.Mkdir(dir, 0700); err != nil {
							t.Error(err)
							continue
						}
						launched := false
						r := runExternal(t.Context(), runSpec{"/bin/sh", []string{"-c", "sleep 0.04; echo ok"}, time.Second}, dir, fmt.Sprint(index),
							func(cmd *exec.Cmd) error { return cmd.Start() }, func(int) error {
								launched = true
								now := active.Add(1)
								for p := peak.Load(); now > p && !peak.CompareAndSwap(p, now); p = peak.Load() {
								}
								return nil
							}, func(string) error { return nil })
						if launched {
							active.Add(-1)
						}
						if r.Outcome != "SUCCESS" || !r.GroupStopped {
							t.Error(r)
							continue
						}
						results.Add(1)
					}
				})
			}
			for i := range n {
				in <- i
			}
			close(in)
			workers.Wait()
			elapsed := time.Since(start)
			if results.Load() != n || peak.Load() > int32(slots) || active.Load() != 0 {
				t.Fatal(results.Load(), peak.Load(), active.Load())
			}
			t.Logf("tasks=%d slots=%d peak=%d elapsed=%s rate=%.2f/s", n, slots, peak.Load(), elapsed, float64(n)/elapsed.Seconds())
		})
	}
}
