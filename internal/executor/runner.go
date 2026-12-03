package executor

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/journal"
)

const maxExecutionOutput = 1 << 20

type boundedLog struct {
	f         *os.File
	bytes     int
	truncated bool
	err       error
}

func (b *boundedLog) Write(p []byte) (int, error) {
	size := min(len(p), maxExecutionOutput-b.bytes)
	if size < len(p) {
		b.truncated = true
	}
	if size > 0 && b.err == nil {
		n, err := b.f.Write(p[:size])
		b.bytes += n
		b.err = err
	}
	return len(p), nil
}

func executionLog(dir, name string) (*boundedLog, error) {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	return &boundedLog{f: f}, err
}

type runSpec struct {
	executable string
	args       []string
	timeout    time.Duration
}

func runExternal(ctx context.Context, spec runSpec, dir, launch string, start func(*exec.Cmd) error, running func(int) error, stopping func(string) error) journal.ExecutionResult {
	return runExternalObserved(ctx, spec, dir, launch, start, running, stopping, &journal.ProcessObservation{})
}

func runExternalObserved(ctx context.Context, spec runSpec, dir, launch string, start func(*exec.Cmd) error, running func(int) error, stopping func(string) error, observed *journal.ProcessObservation) journal.ExecutionResult {
	r := journal.ExecutionResult{Outcome: "START_FAILED", ExitCode: -1, GroupStopped: true}
	stdout, err := executionLog(dir, "stdout.log")
	if err != nil {
		return r
	}
	stderr, err := executionLog(dir, "stderr.log")
	if err != nil {
		_ = stdout.f.Close()
		return r
	}
	defer stdout.f.Close()
	defer stderr.f.Close()
	r.Stdout, r.Stderr = "stdout.log", "stderr.log"
	cmd := exec.Command(spec.executable, spec.args...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + dir, "TMPDIR=" + dir, "TASKMESH_LAUNCH_ID=" + launch}
	cmd.Stdout, cmd.Stderr = io.Writer(stdout), io.Writer(stderr)
	cmd.WaitDelay = 2 * time.Second
	configureProcess(cmd)
	if err = start(cmd); err != nil {
		return r
	}
	r.GroupStopped = false
	observed.PID = cmd.Process.Pid
	runCtx, cancel := context.WithTimeout(ctx, spec.timeout)
	defer cancel()
	pending := make(chan error, 1)
	go func() { pending <- observeProcess(cmd) }()
	runErr := running(cmd.Process.Pid)
	if runErr != nil {
		cancel()
	}
	select {
	case waitObservation := <-pending:
		if waitObservation == nil {
			// 已退出的直接子进程仍未回收，进程组标识尚未复用。
			observed.KillSent = terminateProcess(cmd, true)
		} else {
			runErr = waitObservation
			_ = cmd.Process.Kill()
		}
	case <-runCtx.Done():
		// 若根进程已经自然退出，保留它的结论，即便取消同时就绪。
		if runErr == nil && processExited(cmd) {
			if err = <-pending; err == nil {
				observed.KillSent = terminateProcess(cmd, true)
			} else {
				runErr = err
				_ = cmd.Process.Kill()
			}
			break
		}
		reason := "CANCELLED"
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			reason = "TIMEOUT"
		}
		if runErr != nil {
			reason = "START_FACT_FAILED"
		}
		if err = stopping(reason); err != nil {
			reason = "STOP_FACT_FAILED"
		}
		if runErr == nil && processExited(cmd) {
			if err = <-pending; err == nil {
				observed.KillSent = terminateProcess(cmd, true)
			} else {
				runErr = err
				_ = cmd.Process.Kill()
			}
			break
		}
		observed.TermSent = terminateProcess(cmd, false)
		timer := time.NewTimer(500 * time.Millisecond)
		<-timer.C
		observed.KillSent = terminateProcess(cmd, true)
		<-pending
		r.Outcome = reason
	}
	waitErr := cmd.Wait()
	if cmd.ProcessState != nil {
		r.ExitCode = cmd.ProcessState.ExitCode()
	}
	if r.Outcome == "START_FAILED" {
		r.Outcome = "SUCCESS"
		if waitErr != nil {
			r.Outcome = "EXIT_FAILED"
		}
	}
	for range 20 {
		r.GroupStopped = processTreeGone(cmd)
		if r.GroupStopped {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if runErr != nil {
		r.Outcome = "START_FACT_FAILED"
	} else {
		observed.RootExited = cmd.ProcessState != nil
		observed.RootReaped = cmd.ProcessState != nil
		observed.GroupGone = r.GroupStopped
		observed.ObservedUS = time.Now().UnixMicro()
	}
	r.Truncated = stdout.truncated || stderr.truncated
	if errors.Join(stdout.err, stderr.err, stdout.f.Sync(), stderr.f.Sync()) != nil {
		r.Outcome = "OUTPUT_FAILED"
	}
	// 只报告受管理的进程组。自行脱组的资产不属于受信执行契约。
	return r
}
