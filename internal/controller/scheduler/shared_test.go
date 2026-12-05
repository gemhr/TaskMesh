package scheduler

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gemhr/TaskMesh/internal/platform/mysql/mysqlquery"
)

func TestSharedAgingMySQL(t *testing.T) {
	dir := os.Getenv("TASKMESH_SESSION_EVIDENCE")
	if dir == "" || !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage9-wp3-") {
		t.Skip("需要 WP4 隔离环境")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := mysql.FromEnv()
	must(err)
	cfg.InterpolateParams = true
	db, err := mysql.Open(ctx, cfg)
	must(err)
	defer db.Close()
	for _, query := range []string{
		"INSERT INTO executor_nodes(id,session_epoch,lease_until,capabilities) VALUES('aging',1,TIMESTAMPADD(SECOND,15,UTC_TIMESTAMP(6)),'VERSION')",
		"INSERT INTO executor_bindings(executor_id,volume_id) VALUES('aging','11111111111111111111111111111111')",
		"INSERT INTO executor_registrations(executor_id,instance_id,session_epoch,credential_hash) VALUES('aging','22222222222222222222222222222222',1,UNHEX(SHA2('fixture',256)))",
	} {
		_, err = db.ExecContext(ctx, query)
		must(err)
	}
	s := New(db)
	r, err := s.RegisterResource(ctx, "aging", "controlled-sql", "aging", "aging")
	must(err)
	g := generation.New(db)
	submit := func(key, p string) int64 {
		t.Helper()
		plan := generation.Plan{Environments: []generation.EnvironmentPlan{{ResourceType: "controlled-sql", Capability: "aging", Source: "MANUAL", Priority: p, ResourceIDs: []int64{r}, Versions: []string{"aging"}}}}
		job, err := g.Accept(ctx, "aging", key, plan)
		must(err)
		must(g.Initialize(ctx, job, plan, 1))
		b, err := g.Claim(ctx, job, key, time.Second)
		must(err)
		must(g.Generate(ctx, b))
		_, err = g.CheckComplete(ctx, job)
		must(err)
		return job
	}
	low := submit("old-low", "LOW")
	normal := submit("old-normal", "NORMAL")
	firstHigh := submit("first-high", "HIGH")
	for i := range 20 {
		submit(fmt.Sprintf("fresh-high-%d", i), "HIGH")
	}
	queue, err := s.waiting(ctx, nil)
	must(err)
	if len(queue) != 18 || queue[0].job != firstHigh || queue[16].job != normal || queue[17].job != low {
		t.Fatal(queue)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ok, err := s.scheduleWaiting(ctx, mysqlquery.New(db), log, queue[17])
	must(err)
	if ok {
		t.Fatal("unhealthy resource allocated")
	}
	var original, eligible int64
	must(db.QueryRowContext(ctx, `SELECT TIMESTAMPDIFF(MICROSECOND,'1970-01-01',resource_wait_started_at),
 TIMESTAMPDIFF(MICROSECOND,'1970-01-01',next_schedule_at) FROM environment_runs WHERE job_id=?`, low).Scan(&original, &eligible))
	if original != queue[17].start.Time.UnixMicro() || eligible <= original {
		t.Fatal(original, eligible)
	}
	time.Sleep(1350 * time.Millisecond)
	s = New(db)
	firstPromotion := queue[17].now.Add(AgingInterval + time.Second)
	queue, err = s.waiting(ctx, &firstPromotion)
	must(err)
	if queue[0].job != normal || queue[0].effective != 2 || queue[len(queue)-1].job != low || queue[len(queue)-1].effective != 1 {
		t.Fatal(queue)
	}
	allPromoted := firstPromotion.Add(AgingInterval)
	queue, err = s.waiting(ctx, &allPromoted)
	must(err)
	if queue[0].job != low || queue[1].job != normal || queue[0].effective != 2 {
		t.Fatal(queue)
	}
	must(s.SetHealth(ctx, r, "HEALTHY"))
	ok, err = s.scheduleWaiting(ctx, mysqlquery.New(db), log, queue[0])
	must(err)
	if !ok {
		t.Fatal("aged low did not pass real T4")
	}
	var binding int64
	must(db.QueryRowContext(ctx, `SELECT e.job_id FROM environment_resources r JOIN environment_runs e ON e.id=r.environment_run_id WHERE r.id=?`, r).Scan(&binding))
	if binding != low {
		t.Fatal(binding, low)
	}
	old := sql.NullTime{Valid: true, Time: time.Now().Add(-24 * time.Hour)}
	if effectivePriority(0, old, time.Now()) != 2 || effectivePriority(1, sql.NullTime{}, time.Now()) != 1 {
		t.Fatal("cap or unknown behavior")
	}
	must(os.WriteFile(filepath.Join(dir, "aging-actual-t4.txt"), []byte(fmt.Sprintf("fresh policy winner %d\nnormal after one interval %d\nold low after two intervals %d\nactual T4 owner %d\n16 high candidates from 21\nretry next after original %t\n", firstHigh, normal, low, binding, eligible > original)), 0600))
}
