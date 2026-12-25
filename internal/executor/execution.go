package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
	"github.com/gemhr/TaskMesh/internal/platform/resourcelease"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (c *CommandControl) execute(ctx context.Context, cfg executionConfig, log *slog.Logger) {
	if err := c.journal.RecoverExecutions(ctx); err != nil {
		log.Error("execution_recovery_failed", "error", err)
		return
	}
	uncertain, err := c.journal.HasUncertainExecution(ctx)
	if err != nil || uncertain {
		log.Warn("execution_quarantined", "uncertain", uncertain, "error", err)
		if uncertain {
			c.reconcileUncertain(ctx, log)
		}
		return
	}
	work, stop := context.WithCancel(ctx)
	type candidate struct {
		receipt journal.Receipt
		spec    runSpec
	}
	in := make(chan candidate)
	var workers sync.WaitGroup
	var active sync.Map
	for range cfg.slots {
		workers.Go(func() {
			for x := range in {
				if work.Err() == nil {
					releaseSlot := observability.From(work).Active("executor_slots_used")
					err := c.executeWithRunner(work, cfg.root, x.receipt, x.spec, cfg.runner)
					releaseSlot()
					if err != nil {
						log.Warn("execution_candidate_pending", "message_id", x.receipt.Envelope.MessageID, "error", err)
						if errors.Is(err, errHoldExecution) {
							stop()
						}
					}
				}
				active.Delete(x.receipt.Seq)
			}
		})
	}
	defer func() { stop(); close(in); workers.Wait() }()
	var cursor int64
	for work.Err() == nil {
		backlog, _, err := c.journal.ReportBacklog(work)
		safetyBacklog, safetyErr := c.journal.SafetyBacklog(work)
		if err != nil || safetyErr != nil || backlog >= maxPendingResults || safetyBacklog >= maxPendingResults {
			if !waitSession(work, time.Second) {
				return
			}
			continue
		}
		batch, err := c.journal.RegisteredCandidates(work, c.identity.SessionEpoch, cursor, cfg.slots)
		if err != nil && work.Err() == nil {
			log.Warn("execution_scan_failed", "error", err)
		}
		if len(batch) == 0 {
			cursor = 0
			if !waitSession(work, 500*time.Millisecond) {
				return
			}
			continue
		}
		for _, x := range batch {
			cursor = x.Seq
			spec, ok := cfg.asset(x)
			if !ok {
				continue
			}
			if _, loaded := active.LoadOrStore(x.Seq, struct{}{}); loaded {
				continue
			}
			select {
			case in <- candidate{x, spec}:
			case <-work.Done():
				return
			}
		}
	}
}

var errHoldExecution = errors.New("执行证据不足，保留本地容量")

type executionRunner func(context.Context, runSpec, string, string, func(func() error) error, func(int) error, func(string) error) journal.ExecutionResult

func (c *CommandControl) executeWithRunner(ctx context.Context, root string, x journal.Receipt, spec runSpec, runner executionRunner) error {
	ctx, cancelExecution := context.WithCancelCause(ctx)
	var renewalDone chan struct{}
	defer func() {
		cause := context.Cause(ctx)
		cancelExecution(nil)
		if renewalDone != nil {
			<-renewalDone
		}
		if cause == nil {
			return
		}
		outcome := "cancelled"
		if errors.Is(cause, journal.ErrJobStopped) {
			outcome = "job_stop"
		}
		switch {
		case errors.Is(cause, resourcelease.ErrBudget):
			outcome = "budget_exhausted"
		case c.authority.Err() != nil || status.Code(cause) == codes.FailedPrecondition || status.Code(cause) == codes.PermissionDenied:
			outcome = "authority_lost"
		}
		observability.From(ctx).Event("execution_cancel", outcome, 1)
		if outcome == "budget_exhausted" || outcome == "authority_lost" {
			slog.WarnContext(ctx, "execution_authority_ended", "reason", outcome, "executor_id", c.identity.GetExecutorId(), "epoch", c.identity.GetSessionEpoch(), "job_id", x.Envelope.ManifestID, "attempt_id", x.Envelope.AttemptID, "resource_id", x.Envelope.ResourceID)
		}
	}()
	if _, loaded := c.activeExecution.LoadOrStore(x.Envelope.AttemptID, activeExecution{job: x.Envelope.ManifestID, cancel: cancelExecution}); loaded {
		return errors.New("Attempt 已由本地执行槽持有")
	}
	defer c.activeExecution.Delete(x.Envelope.AttemptID)
	var observation journal.ProcessObservation
	productionRunner := runner == nil
	if runner == nil {
		runner = func(ctx context.Context, spec runSpec, dir, launch string, gate func(func() error) error, running func(int) error, stop func(string) error) journal.ExecutionResult {
			return runExternalObserved(ctx, spec, dir, launch, func(cmd *exec.Cmd) error { return gate(cmd.Start) }, running, stop, &observation)
		}
	}
	granted, deadline, err := c.AuthorizeStart(ctx, x)
	if err != nil {
		switch status.Code(err) {
		case codes.FailedPrecondition, codes.PermissionDenied, codes.DataLoss, codes.NotFound:
			return errors.Join(err, c.journal.BlockControl(ctx, x, err.Error()))
		}
		return err
	}
	launch := granted.LaunchId
	dir := filepath.Join(root, c.identity.VolumeId, launch)
	if err = os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return err
	}
	if err = c.journal.BeginExecution(ctx, x.Seq, launch, c.identity.InstanceId, dir, time.Now().UnixMicro(),
		spec.timeout.Milliseconds(), max(0, time.Until(deadline).Milliseconds())); err != nil {
		return err
	}
	x.State = "AUTHORIZED"
	gate := c.jobGate(x.Envelope.ManifestID)
	startAttempted, stopBeforeStart := false, false
	persist := func(f func(context.Context) error) error {
		local, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Second)
		defer cancel()
		return f(local)
	}
	closeGate := func(reason string) error {
		gate.Lock()
		defer gate.Unlock()
		return persist(func(local context.Context) error { return c.journal.CloseExecutionGate(local, x.Seq, launch, reason) })
	}
	start := func(launchProcess func() error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// gRPC 在门外，实际 Start 与 SQLite 封门提交使用同一把门。
		repeated, current, err := c.AuthorizeStart(ctx, x)
		if err != nil {
			stopBeforeStart = errors.Is(err, journal.ErrJobStopped) || (status.Code(err) == codes.FailedPrecondition && status.Convert(err).Message() == "job stopped")
			return err
		}
		if repeated.LaunchId != launch {
			return errors.New("中心启动身份发生变化")
		}
		var lease *resourcelease.Lease
		if x.Envelope.ResourceID != 0 {
			access := c.resourceRequest(x, launch)
			var sent time.Time
			first, accessErr := controlCall(ctx, func(call context.Context) (*pb.ResourceAccessReceipt, error) {
				sent = time.Now()
				return c.client.AccessResource(call, access)
			})
			if accessErr != nil {
				return accessErr
			}
			lease, err = resourcelease.New(ctx, cancelExecution, sent, first.GetLeaseRemainingMs())
			if err != nil {
				if errors.Is(err, resourcelease.ErrBudget) {
					observability.From(ctx).Event("resource_initial_confirmation", "budget_insufficient", 1)
				}
				return err
			}
			renewalDone = make(chan struct{})
			go func() {
				defer close(renewalDone)
				c.renewResource(ctx, cancelExecution, access, lease)
			}()
		}
		gate.Lock()
		defer gate.Unlock()
		open, err := c.journal.ExecutionOpen(ctx, x.Seq, launch)
		if err != nil {
			return err
		}
		if !open {
			stopBeforeStart, err = c.journal.JobStopped(ctx, x.Envelope.ManifestID)
			if err != nil {
				return err
			}
		}
		now := time.Now()
		if !open || ctx.Err() != nil || c.authority.Err() != nil || !now.Before(current) || !now.Before(deadline) ||
			(lease != nil && !now.Before(lease.Deadline())) {
			return errors.New("本地启动门已关闭或授权过期")
		}
		startAttempted = true
		return launchProcess()
	}
	result := journal.ExecutionResult{Outcome: "START_FAILED", ExitCode: -1, GroupStopped: true}
	// 领取先于创建专用目录，避免启动意图提交失败后目录阻塞同一 launch_id。
	dirErr := os.Mkdir(dir, 0700)
	if dirErr == nil {
		running := func() {}
		result = runner(ctx, spec, dir, launch, start, func(pid int) error {
			running = observability.From(ctx).Active("runners")
			return persist(func(local context.Context) error {
				return c.journal.ExecutionStarted(local, x.Seq, launch, pid, time.Now().UnixMicro())
			})
		}, closeGate)
		running()
		observability.From(ctx).Event("runner_return", "finished", 1)
	}
	if !startAttempted && (stopBeforeStart || errors.Is(context.Cause(ctx), journal.ErrJobStopped)) {
		err = persist(func(local context.Context) error { _, e := c.journal.RecordSuppressedStart(local, x); return e })
		if err != nil {
			return errors.Join(errHoldExecution, err)
		}
		return nil
	}
	if x.Envelope.CaseCount > 0 && result.GroupStopped {
		result.CaseOutcomes = readCaseOutcomes(dir, x.Envelope.CaseCount)
		if filepath.Base(spec.executable) == "ci_signal.py" && result.Outcome == "SUCCESS" {
			result.Signal = readSignal(dir, spec.args, result.CaseOutcomes)
			if result.Signal == nil {
				result.Outcome = "OUTPUT_FAILED"
				result.CaseOutcomes = nil
			}
		}
		if (result.Outcome == "SUCCESS" || result.Outcome == "EXIT_FAILED") && !completeCaseOutcomes(result.CaseOutcomes, x.Envelope.CaseCount) {
			result.Outcome = "OUTPUT_FAILED"
		}
	}
	result.EndedUS = time.Now().UnixMicro()
	if err = persist(func(local context.Context) error {
		if productionRunner && !startAttempted && result.Outcome == "START_FAILED" {
			return c.journal.FinishBeforeStart(local, x.Seq, launch, result)
		}
		return c.journal.FinishObservedExecution(local, x.Seq, launch, result, observation)
	}); err != nil {
		return errors.Join(errHoldExecution, err, dirErr)
	}
	if !result.GroupStopped {
		return fmt.Errorf("%w: launch %s", errHoldExecution, launch)
	}
	return dirErr
}

func (c *CommandControl) reconcileUncertain(ctx context.Context, log *slog.Logger) {
	var cursor int64
	for ctx.Err() == nil {
		batch, err := c.journal.UncertainExecutions(ctx, cursor, journal.MaxBatch)
		if err != nil {
			log.Warn("execution_reconcile_scan", "error", err)
			return
		}
		if len(batch) == 0 {
			return
		}
		for _, x := range batch {
			cursor = x.Seq
			if x.Envelope.Epoch >= c.identity.SessionEpoch {
				continue
			}
			launch, _, _, err := c.journal.ExecutionEvidence(ctx, x.Seq)
			if err == nil {
				v, callErr := controlCall(ctx, func(call context.Context) (*pb.ReceiptDecision, error) {
					return c.client.ReconcileExecution(call, c.receipt(x))
				})
				err = callErr
				if err == nil && v.GetKind() == pb.ReceiptDecision_OBSERVE_ONLY && v.GetHistoricalLaunchId() == launch {
					err = c.journal.NoteExecutionReconciled(ctx, x.Seq, launch)
					if err == nil {
						log.Info("historical_execution_observed", "job_id", x.Envelope.ManifestID,
							"unit_id", x.Envelope.UnitID, "attempt_id", x.Envelope.AttemptID, "launch_id", launch,
							"epoch", c.identity.SessionEpoch, "historical_epoch", x.Envelope.Epoch, "outcome", "observe_only")
					}
				}
			}
			if err != nil {
				log.Warn("execution_reconcile_pending", "message_id", x.Envelope.MessageID, "error", err)
			}
		}
	}
}
