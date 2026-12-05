package executor

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
	"github.com/gemhr/TaskMesh/internal/platform/result"
)

const safetyPage = 64

func (c *CommandControl) reportSafety(ctx context.Context, workers int, stats *reporterStats, log *slog.Logger, revoke func()) {
	nextLog := time.Now().Add(5 * time.Second)
	reportLoop(ctx, workers, safetyPage, stats, log, revoke, c.journal.SafetyEvidenceBound,
		func(work context.Context, after, through, now int64, limit int) ([]journal.ReportCandidate, error) {
			if time.Now().After(nextLog) {
				n, err := c.journal.SafetyBacklog(work)
				log.Info("safety_reporter_progress", "pending", n, "confirmed", stats.confirmed.Load(), "accepted", stats.accepted.Load(),
					"replayed", stats.replays.Load(), "retries", stats.retries.Load(), "blocked", stats.blocked.Load(), "peak", stats.peak.Load(), "error", err)
				nextLog = time.Now().Add(5 * time.Second)
			}
			return c.journal.DueSafetyEvidence(work, after, through, now, limit)
		},
		func(work context.Context, x journal.ReportCandidate, lost func()) {
			c.reportSafetyOne(work, x, stats, log, lost)
		})
}

func (c *CommandControl) reportSafetyOne(ctx context.Context, x journal.ReportCandidate, stats *reporterStats, log *slog.Logger, lost func()) {
	item, err := c.journal.SafetyEvidenceForReport(ctx, x.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return
	}
	if err == nil {
		var evidence result.SafetyEvidence
		evidence, err = result.DecodeSafety(item.ID, item.Body, item.Digest)
		if err == nil && (evidence.ExecutorID != c.identity.GetExecutorId() || evidence.VolumeID != c.identity.GetVolumeId()) {
			err = journal.ErrStopConflict
		}
		if err == nil {
			start := time.Now()
			n := stats.active.Add(1)
			for p := stats.peak.Load(); n > p && !stats.peak.CompareAndSwap(p, n); p = stats.peak.Load() {
			}
			call, cancel := context.WithTimeout(ctx, 5*time.Second)
			stop := context.AfterFunc(c.authority, cancel)
			reply, sendErr := c.client.ReportStopEvidence(call, &pb.StopEvidenceRequest{Session: c.identity, EvidenceId: item.ID, Body: item.Body, Sha256: item.Digest})
			stop()
			cancel()
			stats.active.Add(-1)
			stats.rpcMicros.Add(time.Since(start).Microseconds())
			err = sendErr
			if err == nil {
				if reply.GetEvidenceId() != item.ID || reply.GetAttemptId() != evidence.AttemptID ||
					!bytes.Equal(reply.GetSha256(), item.Digest) || (reply.GetDecision() != result.Safe && reply.GetDecision() != result.ResourcePending) {
					err = journal.ErrStopConflict
				} else {
					stats.accepted.Add(1)
					if reply.Replayed {
						observability.From(ctx).Event("reporter_t10", "center_replayed", 1)
					} else {
						observability.From(ctx).Event("reporter_t10", "center_accepted", 1)
					}
					if reply.Replayed {
						stats.replays.Add(1)
					}
					local, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
					start = time.Now()
					err = c.journal.ConfirmSafetyEvidence(local, x.Seq, item.ID, item.Digest, reply.Decision, time.Now().UnixMicro())
					cancel()
					stats.confirmMicros.Add(time.Since(start).Microseconds())
					if err == nil {
						stats.confirmed.Add(1)
						observability.From(ctx).Event("reporter_t10", "journal_confirmed", 1)
						return
					}
				}
			}
		} else {
			err = errors.Join(journal.ErrStopConflict, err)
		}
	}
	handleReportFailure(ctx, x, err, stats, log, lost, c.journal.DeferSafetyEvidence, "reporter_t10")
}
