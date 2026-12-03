package session

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
)

func TestAggregationScale(t *testing.T) {
	_, _, dir := real(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	cfg, err := mysql.FromEnv()
	must(t, err)
	// 专项复验使用已验证的可选客户端参数插值，事务和持久配置不变。
	cfg.InterpolateParams = true
	db, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer db.Close()
	observerCfg := cfg
	observerCfg.Timeout = 30 * time.Second
	observer, err := mysql.Open(ctx, observerCfg)
	must(t, err)
	defer observer.Close()
	address := serveFixture(t, ctx, New(db))
	clients := make([]pb.ExecutorControlClient, 8)
	for i := range clients {
		clients[i] = client(t, address)
	}
	const total, jobCount = 105000, 15
	ids := make([]int64, 0, jobCount)
	identities := map[string]*pb.SessionIdentity{}
	requests := make([]*pb.RegisterExecutorRequest, jobCount)
	sessions := make([]*pb.ExecutorSession, jobCount)
	for i := range requests {
		r := request(fmt.Sprintf("scale-%02d", i), 1)
		s, err := clients[i%8].RegisterExecutor(ctx, r)
		must(t, err)
		identities[r.ExecutorId] = authIdentity(r, s)
		requests[i], sessions[i] = r, s
	}
	beatCtx, stopBeat := context.WithCancel(ctx)
	var beats sync.WaitGroup
	var hbfails atomic.Int64
	beats.Go(func() {
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for i := 0; ; i = (i + 1) % jobCount {
			select {
			case <-beatCtx.Done():
				return
			case <-tick.C:
				call, cancel := context.WithTimeout(beatCtx, time.Second)
				_, err := clients[i%8].Heartbeat(call, heart(requests[i], sessions[i]))
				cancel()
				if err != nil && beatCtx.Err() == nil {
					hbfails.Add(1)
				}
			}
		}
	})
	defer func() { stopBeat(); beats.Wait() }()
	stage := time.Now()
	for _, r := range requests {
		ids = append(ids, planCommands(t, ctx, observer, r.ExecutorId, r.ExecutorId, total/jobCount))
	}
	genTime := time.Since(stage)
	store := outbox.New(observer)
	var rounds []map[string]any
	var claimed, settled int
	for settled < total {
		const checkpoint = 5000
		n := min(checkpoint, total-settled)
		claims := make([]outbox.Claim, 0, n)
		clock := time.Now()
		for len(claims) < n {
			batch, _, err := store.ClaimBatch(ctx, "stage7-scale", min(500, n-len(claims)), 3*time.Minute)
			must(t, err)
			if len(batch) == 0 {
				t.Fatal("missing legal outbox claims", settled, len(claims))
			}
			claims = append(claims, batch...)
		}
		claimTime := time.Since(clock)
		prepared := make([]*pb.ReportExecutionRequest, n)
		preparation := controlLoadWith(t, ctx, observer, n, 0, 6, 4*time.Second, func(call context.Context, i, w int) error {
			var err error
			prepared[i], err = prepareReport(call, clients[w], identities[claims[i].ExecutorID], claims[i], int64(claimed+i+1))
			return err
		})
		if preparation.Success != n {
			t.Fatal(preparation)
		}
		claimed += n
		sample := samplePool(db)
		settledRound := controlLoadWith(t, ctx, observer, n, 0, 6, 4*time.Second, func(call context.Context, i, w int) error {
			receipt, err := clients[w].ReportExecution(call, prepared[i])
			if err == nil && receipt.GetReplayed() {
				return fmt.Errorf("unexpected replay")
			}
			return err
		})
		pool := sample()
		if settledRound.Success != n {
			t.Fatal(settledRound)
		}
		settled += n
		rounds = append(rounds, map[string]any{"through": settled, "count": n, "claim_seconds": claimTime.Seconds(), "preparation": preparation, "settlement": settledRound, "pool": pool})
		evidence(t, dir, "scale-checkpoints", map[string]any{"settled": settled, "generation_seconds": genTime.Seconds(), "rounds": rounds, "hb_errors": hbfails.Load(), "jobs": jobCount, "executors": jobCount})
	}
	query := aggregation.New(observer)
	var tally int64
	var snapshots []aggregation.Progress
	aggStart := time.Now()
	for _, id := range ids {
		p, err := query.Progress(ctx, id)
		must(t, err)
		if p.ExecutionSettled || !p.GenerationComplete || p.SettledResults != total/jobCount || p.Success != p.SettledResults {
			t.Fatal(p)
		}
		snapshots = append(snapshots, p)
		tally += p.SettledResults
	}
	aggTime := time.Since(aggStart)
	evidence(t, dir, "scale-projection", map[string]any{"projected": tally, "projection_seconds": aggTime.Seconds(), "jobs": snapshots})
	var maxAttempt int64
	must(t, observer.QueryRowContext(ctx, "SELECT MAX(attempt_id) FROM execution_reports").Scan(&maxAttempt))
	var count, verified int64
	var audits []map[string]int64
	for after := int64(0); after < maxAttempt; after += 5000 {
		var rows, valid int64
		end := after + 5000
		must(t, observer.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(u.current_attempt_id=a.id AND g.launch_id=r.launch_id
		   AND a.status='FINISHED' AND r.original_epoch=a.executor_session_epoch AND SHA2(r.result_body,256)=LOWER(HEX(r.result_digest))
		   AND n.volume_id=c.volume_id AND o.attempt_id=a.id AND r.report_seq=1),0)
		 FROM execution_reports r FORCE INDEX(PRIMARY)
		 STRAIGHT_JOIN execution_attempts a ON a.id=r.attempt_id
		 STRAIGHT_JOIN execution_units u ON u.id=a.execution_unit_id
		 STRAIGHT_JOIN execution_start_grants g ON g.attempt_id=a.id
		 STRAIGHT_JOIN execution_receipts c ON c.attempt_id=a.id
		 STRAIGHT_JOIN executor_bindings n ON n.executor_id=a.executor_id
		 STRAIGHT_JOIN outbox_events o ON o.message_id=c.message_id
		 WHERE r.attempt_id>? AND r.attempt_id<=?`, after, end).Scan(&rows, &valid))
		count += rows
		verified += valid
		audits = append(audits, map[string]int64{"after": after, "through": end, "rows": rows, "verified": valid})
		evidence(t, dir, "scale-audit-checkpoints", map[string]any{"count": count, "verified": verified, "ranges": audits})
	}
	if tally != total || count != total || verified != total || hbfails.Load() != 0 {
		t.Fatal(tally, count, verified, hbfails.Load())
	}
	evidence(t, dir, "scale-final", map[string]any{"verified": verified, "unique": count, "projection_count": tally, "projection_seconds": aggTime.Seconds(), "jobs": snapshots, "hb_errors": hbfails.Load()})
}
