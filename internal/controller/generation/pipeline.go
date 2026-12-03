package generation

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	driver "github.com/go-sql-driver/mysql"
)

type PipelineOptions struct {
	Workers, QueueCapacity int
	Lease                  time.Duration
	ReadFullManifest       bool
}

type PipelineStats struct {
	Claim, Generation, Completion                       time.Duration
	SnapshotRead, SnapshotDecode                        time.Duration
	SnapshotBytes, MetadataReads, Chunks                int
	PeakQueue, Backpressure, PeakT3, PeakInUse, Retries int
	T3Millis                                            []float64
}

// GenerateJob 枚举持久范围，Worker 按批次即时认领，最后依据持久 DONE 判断完成。
// control 可保留单独的进度及完成连接预算。
func (s *Service) GenerateJob(ctx context.Context, control *sql.DB, jobID int64, opts PipelineOptions) (PipelineStats, error) {
	var stats PipelineStats
	if opts.Workers < 1 || opts.Workers > 64 || opts.QueueCapacity < 1 || opts.QueueCapacity > 1024 || opts.Lease.Microseconds() < 1 {
		return stats, errors.New("无效的生成 Worker、队列或 Lease")
	}
	if control == nil {
		control = s.db
	}
	var items, batchSize int
	var completed bool
	if err := control.QueryRowContext(ctx, `SELECT m.item_count,m.batch_size,j.generated_at IS NOT NULL
 FROM manifests m JOIN jobs j ON j.id=m.job_id WHERE m.job_id=?`, jobID).Scan(&items, &batchSize, &completed); err != nil {
		return stats, err
	}
	if completed {
		return stats, nil
	}
	total := 1 + (items-1)/batchSize
	run := *s
	run.projectManifest = !opts.ReadFullManifest
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	queue := make(chan int32, opts.QueueCapacity)
	var active, peakActive atomic.Int32
	var mu sync.Mutex
	var workers sync.WaitGroup
	runID := rand.Text()
	for i := 0; i < opts.Workers; i++ {
		workers.Go(func() {
			owner := fmt.Sprintf("%s-%d", runID, i)
			for batch := range queue {
				if ctx.Err() != nil {
					return
				}
				result, err := run.runBatch(ctx, control, jobID, batch, owner, opts.Lease, func() func() {
					current := active.Add(1)
					for peak := peakActive.Load(); current > peak; peak = peakActive.Load() {
						if peakActive.CompareAndSwap(peak, current) {
							break
						}
					}
					return func() { active.Add(-1) }
				})
				if err != nil {
					cancel(fmt.Errorf("Batch %d: %w", batch, err))
					return
				}
				mu.Lock()
				stats.Claim += result.claim
				stats.SnapshotBytes += result.measurement.SnapshotBytes
				stats.SnapshotRead += result.measurement.Read
				stats.SnapshotDecode += result.measurement.Decode
				stats.Chunks += result.measurement.Chunks
				if result.t3 > 0 {
					stats.T3Millis = append(stats.T3Millis, float64(result.t3)/float64(time.Millisecond))
					stats.MetadataReads++
				}
				stats.PeakInUse = max(stats.PeakInUse, result.peakInUse)
				stats.Retries += result.retries
				mu.Unlock()
			}
		})
	}
	started := time.Now()
produce:
	for i := 0; i < total; i++ {
		if ctx.Err() != nil {
			break
		}
		select {
		case queue <- int32(i):
			stats.PeakQueue = max(stats.PeakQueue, len(queue))
		default:
			stats.Backpressure++
			stats.PeakQueue = cap(queue)
			select {
			case queue <- int32(i):
			case <-ctx.Done():
				break produce
			}
		}
	}
	close(queue)
	workers.Wait()
	stats.Generation = time.Since(started)
	stats.PeakT3 = int(peakActive.Load())
	if err := context.Cause(ctx); err != nil {
		return stats, err
	}
	started = time.Now()
	progress, err := New(control).CheckComplete(ctx, jobID)
	stats.Completion = time.Since(started)
	if err != nil {
		return stats, err
	}
	if progress != Complete {
		return stats, fmt.Errorf("持久生成状态为 %s", progress)
	}
	return stats, nil
}

type batchRun struct {
	claim, t3          time.Duration
	measurement        BatchMeasurement
	retries, peakInUse int
}

func (s *Service) runBatch(ctx context.Context, control *sql.DB, jobID int64, batch int32, owner string, lease time.Duration, enter func() func()) (batchRun, error) {
	var result batchRun
	deadline := time.Now().Add(lease + 2*time.Second)
	var claim Claim
	transient := 0
	for {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if claim.Generation == 0 {
			started := time.Now()
			next, err := s.claim(ctx, jobID, owner, lease, &batch)
			result.claim += time.Since(started)
			switch {
			case err == nil:
				claim = next
			case errors.Is(err, ErrNoBatch), errors.Is(err, ErrCommitUnknown):
				// 无可认领行可能是锁、存活租约或已提交。未知 Claim 只恢复已核实的原代次。
				var status string
				var owns bool
				readErr := control.QueryRowContext(ctx, `SELECT status,COALESCE(status='CLAIMED' AND BINARY owner=? AND
 claim_generation=? AND lease_until>UTC_TIMESTAMP(6),0) FROM job_batches WHERE job_id=? AND batch_no=?`,
					owner, next.Generation, jobID, batch).Scan(&status, &owns)
				if readErr != nil {
					return result, errors.Join(err, readErr)
				}
				if status == "DONE" {
					return result, nil
				}
				if owns && next.Generation > 0 {
					claim = next
					break
				}
				if status != "PENDING" && status != "CLAIMED" {
					return result, fmt.Errorf("批次已处置: %s", status)
				}
				if time.Now().After(deadline) {
					return result, err
				}
				result.retries++
				if err = waitRetry(ctx, 100*time.Millisecond); err != nil {
					return result, err
				}
				continue
			case retryableMySQL(err) && transient < 4:
				transient++
				result.retries++
				if err = waitRetry(ctx, time.Duration(transient)*25*time.Millisecond); err != nil {
					return result, err
				}
				continue
			default:
				return result, err
			}
		}
		result.measurement = BatchMeasurement{enter: func() func() {
			result.peakInUse = max(result.peakInUse, s.db.Stats().InUse)
			return enter()
		}}
		started := time.Now()
		err := s.generate(ctx, claim, nil, &result.measurement)
		result.t3 = time.Since(started)
		if err == nil {
			return result, nil
		}
		if errors.Is(err, errPermanentPlan) {
			_, failErr := s.FailPermanently(ctx, jobID, fmt.Sprintf("batch-%d", batch), errPermanentPlan.Error(), &claim)
			return result, errors.Join(err, failErr)
		}
		if errors.Is(err, ErrClaim) && transient < 4 {
			claim = Claim{}
		} else if !(retryableMySQL(err) || errors.Is(err, ErrCommitUnknown)) || transient >= 4 {
			return result, err
		}
		// T3 重试重新在锁下读 DONE 和原代次。无法确认提交时不授权新写。
		transient++
		result.retries++
		if waitErr := waitRetry(ctx, time.Duration(transient)*25*time.Millisecond); waitErr != nil {
			return result, errors.Join(err, waitErr)
		}
	}
}

func retryableMySQL(err error) bool {
	var e *driver.MySQLError
	return errors.As(err, &e) && (e.Number == 1205 || e.Number == 1213)
}

func waitRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
