package executor

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const defaultReportWorkers = 2
const maxPendingResults = 20000

type reporterStats struct {
	scanned, accepted, confirmed, replays, retries, blocked, active, peak, rpcMicros, confirmMicros atomic.Int64
}

func (c *CommandControl) reportResults(ctx context.Context, workers int, stats *reporterStats, log *slog.Logger, revoke func()) {
	work, cancel := context.WithCancel(ctx)
	defer cancel()
	in := make(chan journal.ReportCandidate)
	var pool, batch sync.WaitGroup
	for range workers {
		pool.Go(func() {
			for x := range in {
				c.reportOne(work, x, stats, log, func() { cancel(); revoke() })
				batch.Done()
			}
		})
	}
	defer func() { close(in); pool.Wait() }()
	var after, through int64
	nextLog := time.Now().Add(5 * time.Second)
	for work.Err() == nil {
		now := time.Now()
		if now.After(nextLog) {
			count, oldest, err := c.journal.ReportBacklog(work)
			var age time.Duration
			if oldest > 0 {
				age = max(0, now.Sub(time.UnixMicro(oldest)))
			}
			var size int64
			for _, suffix := range []string{"", "-wal"} {
				if info, e := os.Stat(c.journal.Path() + suffix); e == nil {
					size += info.Size()
				}
			}
			log.Info("result_reporter_progress", "pending", count, "oldest_ms", age.Milliseconds(), "journal_bytes", size, "scanned", stats.scanned.Load(),
				"accepted", stats.accepted.Load(), "confirmed", stats.confirmed.Load(), "replayed", stats.replays.Load(), "retries", stats.retries.Load(),
				"blocked", stats.blocked.Load(), "in_flight", stats.active.Load(), "peak", stats.peak.Load(), "error", err)
			nextLog = now.Add(5 * time.Second)
		}
		if after == 0 {
			var err error
			through, err = c.journal.ReportScanBound(work)
			if err != nil {
				if work.Err() == nil {
					log.Warn("result_report_bound_failed", "error", err)
				}
				if !waitSession(work, 250*time.Millisecond) {
					return
				}
				continue
			}
		}
		page, err := c.journal.DueReports(work, after, through, now.UnixMicro(), journal.MaxBatch)
		if err != nil && work.Err() == nil {
			log.Warn("result_report_scan_failed", "error", err)
		}
		for _, x := range page {
			batch.Add(1)
			select {
			case in <- x:
				after = x.Seq
				stats.scanned.Add(1)
			case <-work.Done():
				batch.Done()
			}
		}
		batch.Wait()
		if len(page) < journal.MaxBatch || after >= through {
			after = 0
			if !waitSession(work, 250*time.Millisecond) {
				return
			}
		}
	}
}

func (c *CommandControl) reportOne(ctx context.Context, x journal.ReportCandidate, stats *reporterStats, log *slog.Logger, lost func()) {
	if ctx.Err() != nil {
		return
	}
	receipt, err := c.journal.ReportReceipt(ctx, x.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return
	}
	if err == nil {
		var conclusion string
		request, conclusion, buildErr := c.resultRequest(ctx, receipt)
		err = buildErr
		if err == nil {
			n := stats.active.Add(1)
			for p := stats.peak.Load(); n > p && !stats.peak.CompareAndSwap(p, n); p = stats.peak.Load() {
			}
			start := time.Now()
			response, sendErr := c.sendResult(ctx, request, conclusion)
			stats.rpcMicros.Add(time.Since(start).Microseconds())
			stats.active.Add(-1)
			err = sendErr
			if err == nil {
				stats.accepted.Add(1)
				if response.Replayed {
					stats.replays.Add(1)
				}
				local, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
				start = time.Now()
				err = c.journal.ConfirmReport(local, x.Seq, request.Report.LaunchId, request.Report.ResultSha256, request.ReportSha256, time.Now().UnixMicro())
				stats.confirmMicros.Add(time.Since(start).Microseconds())
				cancel()
				if err == nil {
					stats.confirmed.Add(1)
					return
				}
			}
		}
	}
	if currentSessionError(err) {
		lost()
		return
	}
	if ctx.Err() != nil {
		return
	}
	permanent := errors.Is(err, errInvalidReport) || errors.Is(err, journal.ErrInvalidReceipt)
	switch status.Code(err) {
	case codes.AlreadyExists, codes.InvalidArgument, codes.PermissionDenied, codes.NotFound, codes.FailedPrecondition:
		permanent = true
	}
	if permanent {
		stats.blocked.Add(1)
	} else {
		stats.retries.Add(1)
	}
	// 退避期限持久化；原结果及其身份保持不动。
	base := min(time.Second<<min(x.Failures, 6), time.Minute)
	next := time.Now().Add((base/2 + time.Duration(rand.Int64N(int64(base/2)+1)))).UnixMicro()
	diagnostic := err.Error()
	if len(diagnostic) > 1024 {
		diagnostic = diagnostic[:1024]
	}
	if saveErr := c.journal.DeferReport(ctx, x.Seq, next, diagnostic, permanent); saveErr != nil {
		log.Warn("result_report_retry_write_failed", "seq", x.Seq, "error", saveErr)
	}
	log.Warn("result_report_deferred", "seq", x.Seq, "permanent", permanent, "error", err)
}

func currentSessionError(err error) bool {
	for _, d := range status.Convert(err).Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetDomain() == result.ErrorDomain && info.GetReason() == result.CurrentSessionInvalid {
			return true
		}
	}
	return false
}
