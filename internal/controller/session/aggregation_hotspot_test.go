package session

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
)

func TestAggregationHotspot(t *testing.T) {
	ctx, observer, dir := real(t)
	cfg, err := mysql.FromEnv()
	must(t, err)
	db, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer db.Close()
	endpoint := serveFixture(t, ctx, New(db))
	clients := make([]pb.ExecutorControlClient, 4)
	for i := range clients {
		clients[i] = client(t, endpoint)
	}
	r := request("aggregation-hotspot", 1)
	session, err := clients[0].RegisterExecutor(ctx, r)
	must(t, err)
	identity := authIdentity(r, session)
	keep, stop := context.WithCancel(ctx)
	var heartbeat sync.WaitGroup
	heartbeat.Go(func() {
		timer := time.NewTicker(4 * time.Second)
		defer timer.Stop()
		for {
			select {
			case <-keep.Done():
				return
			case <-timer.C:
				call, cancel := context.WithTimeout(keep, time.Second)
				_, _ = clients[0].Heartbeat(call, heart(r, session))
				cancel()
			}
		}
	})
	defer func() { stop(); heartbeat.Wait() }()
	const n = 2000
	for k, jobs := range []int{1, 8} {
		var ids []int64
		for i := range jobs {
			ids = append(ids, planCommands(t, ctx, observer, r.ExecutorId, fmt.Sprintf("hot-%d-%d", jobs, i), n/jobs))
		}
		var claims []outbox.Claim
		for len(claims) < n {
			batch, _, err := outbox.New(observer).ClaimBatch(ctx, "hotspot", min(500, n-len(claims)), time.Minute)
			must(t, err)
			if len(batch) == 0 {
				t.Fatal(len(claims))
			}
			claims = append(claims, batch...)
		}
		prepared := make([]*pb.ReportExecutionRequest, n)
		setup := controlLoadWith(t, ctx, observer, n, 0, 4, 4*time.Second, func(call context.Context, i, w int) error {
			var err error
			prepared[i], err = prepareReport(call, clients[w], identity, claims[i], int64(k*n+i+1))
			return err
		})
		if setup.Success != n {
			t.Fatal(setup)
		}
		sample := samplePool(db)
		t8 := controlLoadWith(t, ctx, observer, n, 0, 4, 4*time.Second, func(call context.Context, i, w int) error {
			_, err := clients[w].ReportExecution(call, prepared[i])
			return err
		})
		stats := sample()
		if t8.Success != n {
			t.Fatal(t8)
		}
		var got int64
		var example string
		start := time.Now()
		for _, id := range ids {
			summary, err := aggregation.New(observer).Progress(ctx, id)
			must(t, err)
			got += summary.SettledResults
		}
		queryDuration := time.Since(start)
		must(t, observer.QueryRowContext(ctx, `EXPLAIN FORMAT=JSON SELECT u.id,u.plan_key,r.digest FROM execution_units u
   LEFT JOIN execution_reports r ON r.attempt_id=u.current_attempt_id AND r.report_seq=1
   WHERE u.job_id=? AND u.plan_key>? ORDER BY u.plan_key LIMIT 51`, ids[0], 0).Scan(&example))
		if got != n {
			t.Fatal(got)
		}
		evidence(t, dir, fmt.Sprintf("hotspot-%d-jobs", jobs), map[string]any{"jobs": jobs, "workers": 4, "unique": got, "t8": t8, "pool": stats, "aggregate_total_us": queryDuration.Microseconds(),
			"aggregate_writes": 0, "keyset_explain": example})
	}
}
