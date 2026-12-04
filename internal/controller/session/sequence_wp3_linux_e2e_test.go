package session

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
)

func TestEnvironmentSequenceLinux(t *testing.T) {
	if os.Getenv("TASKMESH_WP2_LINUX") != "1" {
		t.Skip("requires isolated Linux")
	}
	ctx, db, dir := real(t)
	plan := makeSequencePlan(6, 2, "sequence-live")
	reuse := makeSequencePlan(1, 2, "sequence-live")
	job := generateSequence(t, ctx, db, "sequence-linux", plan)
	gated := envID(t, ctx, db, job)
	stopPlans := []generation.Plan{makeSequencePlan(1, 2, "sequence-live"), makeSequencePlan(1, 2, "sequence-live")}
	for i := range stopPlans {
		stopPlans[i].Environments[0].Versions[0] = fmt.Sprintf("stop-mode-%d", i)
	}
	orphan := makeSequencePlan(2, 2, "sequence-orphan")
	orphan.Environments[1].Capability = "sequence-healthy"
	assets := map[string]map[int]map[string]any{}
	for _, p := range []any{plan, reuse} {
		raw, e := json.Marshal(p)
		must(t, e)
		key := fmt.Sprintf("%x", sha256.Sum256(raw))
		assets[key] = map[int]map[string]any{}
		for i := range 18 {
			assets[key][i] = map[string]any{"Executable": "sequence.sh", "Args": []string{"1"}, "TimeoutSeconds": 25}
		}
	}
	for k, p := range append(stopPlans, orphan) {
		raw, e := json.Marshal(p)
		must(t, e)
		key := fmt.Sprintf("%x", sha256.Sum256(raw))
		assets[key] = map[int]map[string]any{}
		for i := range 3 * len(p.Environments) {
			delay := "1"
			if i == k || k == 2 && i == 0 {
				delay = "40"
			}
			assets[key][i] = map[string]any{"Executable": "sequence.sh", "Args": []string{delay}, "TimeoutSeconds": 60}
		}
	}
	evidence(t, dir, "sequence-assets", assets)
	must(t, os.WriteFile(filepath.Join(dir, "sequence.sh"), []byte("#!/bin/sh\nset -eu\ndate +%s%N > start_ns\necho $$ > os.pid\nsleep \"$1\"\nprintf '%s' '[\"PASS\",\"PASS\"]' > case-results.json\ndate +%s%N > end_ns\n"), 0600))
	_, port, err := net.SplitHostPort(os.Getenv("TASKMESH_GRPC_ADDR"))
	must(t, err)
	local, e := net.Listen("tcp", "127.0.0.1:0")
	must(t, e)
	secondary := local.Addr().String()
	must(t, local.Close())
	startControllers := func(label string) []*process {
		a := spawn(t, ctx, dir, label+"-a", "controller", "TASKMESH_GRPC_ADDR=0.0.0.0:"+port)
		b := spawn(t, ctx, dir, label+"-b", "controller", "TASKMESH_GRPC_ADDR="+secondary)
		for _, p := range []*process{a, b} {
			p.ready(t, ctx, `"msg":"service_started"`)
		}
		return []*process{a, b}
	}
	cfg, err := mysql.FromEnv()
	must(t, err)
	cfg.User, cfg.Password = "root", os.Getenv("TASKMESH_MYSQL_ROOT_PASSWORD")
	root, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer root.Close()
	gates, err := root.Conn(ctx)
	must(t, err)
	defer gates.Close()
	for i, stmt := range []string{
		fmt.Sprintf(`CREATE TRIGGER wp3_gate0 BEFORE INSERT ON execution_attempts FOR EACH ROW BEGIN IF EXISTS(SELECT 1 FROM execution_units u WHERE u.id=NEW.execution_unit_id AND u.environment_run_id=%d AND u.version_ordinal=1) THEN DO GET_LOCK('wp3_gate0',10); END IF; END`, gated),
		fmt.Sprintf(`CREATE TRIGGER wp3_gate1 BEFORE UPDATE ON outbox_events FOR EACH ROW BEGIN IF NEW.status='CLAIMED' AND EXISTS(SELECT 1 FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id WHERE a.id=NEW.attempt_id AND u.environment_run_id=%d AND u.version_ordinal=1) THEN DO GET_LOCK('wp3_gate1',10); END IF; END`, gated),
		fmt.Sprintf(`CREATE TRIGGER wp3_gate2 BEFORE UPDATE ON environment_runs FOR EACH ROW BEGIN IF NEW.id=%d AND NEW.status='COMPLETED' THEN DO GET_LOCK('wp3_gate2',10); END IF; END`, gated),
	} {
		var acquired int
		must(t, gates.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", fmt.Sprintf("wp3_gate%d", i)).Scan(&acquired))
		if acquired != 1 {
			t.Fatal(acquired)
		}
		_, err = root.ExecContext(ctx, stmt)
		must(t, err)
	}
	controllers := startControllers("sequence-original")
	conn, err := broker.Dial(ctx, 4*time.Second)
	must(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	must(t, err)
	defer ch.Close()
	prefix := strings.TrimSuffix(os.Getenv("TASKMESH_SESSION_BROKER"), "-rabbitmq-1")
	nodes := []string{"sequence-linux-a", "sequence-linux-b"}
	for _, node := range nodes {
		_, err = broker.Declare(ch, node)
		must(t, err)
		name := prefix + "-" + node
		cmd := exec.CommandContext(ctx, "docker", "run", "-d", "--init", "--name", name, "--network", prefix+"_default", "--mount", "type=bind,src="+dir+",dst=/evidence",
			"-e", "TASKMESH_CONTROLLER_TARGET=host.docker.internal:"+port, "-e", "TASKMESH_AMQP_ADDR=rabbitmq:5672",
			"-e", "TASKMESH_AMQP_USER="+os.Getenv("TASKMESH_AMQP_USER"), "-e", "TASKMESH_AMQP_PASSWORD="+os.Getenv("TASKMESH_AMQP_PASSWORD"),
			"-e", "TASKMESH_EXECUTOR_ID="+node, "-e", "TASKMESH_JOURNAL_PATH=/evidence/"+node+".sqlite",
			"-e", "TASKMESH_EXECUTION_ROOT=/evidence/work", "-e", "TASKMESH_EXECUTION_ASSETS=/tmp/sequence-assets.json", "-e", "TASKMESH_EXECUTION_SLOTS=3",
			"python:3.12.6-slim", "/bin/sh", "-ec",
			"cp /evidence/executor-linux /tmp/executor; cp /evidence/sequence-assets.json /evidence/sequence.sh /tmp/; chmod +x /tmp/executor /tmp/sequence.sh; /tmp/executor & echo $! > /evidence/$TASKMESH_EXECUTOR_ID.pid; wait $! || :; exec sleep infinity")
		if raw, e := cmd.CombinedOutput(); e != nil {
			t.Fatalf("start Linux executor: %v %s", e, raw)
		}
		t.Cleanup(func() {
			raw, _ := exec.Command("docker", "logs", name).CombinedOutput()
			_ = os.WriteFile(filepath.Join(dir, node+".log"), raw, 0600)
			_ = exec.Command("docker", "rm", "-f", name).Run()
		})
	}
	catalog := scheduler.New(db)
	wait(t, ctx, 12*time.Second, func() bool {
		var n int
		must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM executor_nodes WHERE id IN (?,?)", nodes[0], nodes[1]).Scan(&n))
		return n == 2
	})
	for i := range 6 {
		rid, e := catalog.RegisterResource(ctx, fmt.Sprintf("live-%d", i), controlledResource, "sequence-live", nodes[i%2])
		must(t, e)
		must(t, catalog.SetHealth(ctx, rid, "HEALTHY"))
	}
	var windows []string
	for i, q := range []string{
		`SELECT CONCAT(e.status,':',e.current_ordinal,':',COUNT(p.attempt_id),':',COUNT(n.current_attempt_id))
 FROM environment_runs e JOIN execution_units u ON u.environment_run_id=e.id AND u.version_ordinal=0
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=u.current_attempt_id
 JOIN execution_units n ON n.environment_run_id=e.id AND n.version_ordinal=1 WHERE e.id=? GROUP BY e.id`,
		`SELECT CONCAT(o.status,':',u.version_ordinal,':',a.resource_fencing_token) FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id
 JOIN outbox_events o ON o.attempt_id=a.id WHERE u.environment_run_id=? AND u.version_ordinal=1`,
		`SELECT CONCAT(e.status,':',r.state,':',COUNT(p.attempt_id)) FROM environment_runs e JOIN environment_resources r ON r.environment_run_id=e.id
 JOIN execution_units u ON u.environment_run_id=e.id AND u.version_ordinal=2 LEFT JOIN resource_safety_settlements p ON p.attempt_id=u.current_attempt_id
 WHERE e.id=? GROUP BY e.id,r.id`,
	} {
		name := fmt.Sprintf("wp3_gate%d", i)
		wait(t, ctx, 32*time.Second, func() bool {
			var n int
			must(t, root.QueryRowContext(ctx, "SELECT COUNT(*) FROM performance_schema.metadata_locks WHERE OBJECT_NAME=? AND LOCK_STATUS='PENDING'", name).Scan(&n))
			return n > 0
		})
		for _, p := range controllers {
			p.kill(t)
		}
		var fact string
		must(t, db.QueryRowContext(ctx, q, gated).Scan(&fact))
		expect := []string{"HANDOFF:1:1:0", "PENDING:1:1", "ACTIVE:OCCUPIED:0"}[i]
		if fact != expect {
			t.Fatal(i, fact, expect)
		}
		windows = append(windows, fact)
		var released sql.NullInt64
		must(t, gates.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", name).Scan(&released))
		_, err = root.ExecContext(ctx, "DROP TRIGGER "+name)
		must(t, err)
		controllers = startControllers(fmt.Sprintf("sequence-resume-%d", i))
	}
	last := ""
	wait(t, ctx, 48*time.Second, func() bool {
		p, e := aggregation.New(db).Progress(ctx, job)
		must(t, e)
		var states string
		must(t, db.QueryRowContext(ctx, `SELECT COALESCE(GROUP_CONCAT(CONCAT(u.environment_run_id,'/',u.version_ordinal,':',u.status,':',COALESCE(a.status,''),':',COALESCE(o.status,'')) ORDER BY u.plan_key),'')
 FROM execution_units u LEFT JOIN execution_attempts a ON a.id=u.current_attempt_id LEFT JOIN outbox_events o ON o.attempt_id=a.id AND o.command_kind='EXECUTE'
 WHERE u.job_id=? AND u.status NOT IN ('COMPLETED','FAILED','SKIPPED','CANCELLED')`, job).Scan(&states))
		if states != last {
			last = states
			t.Logf("current unsettled %s", states)
		}
		return p.Status == "COMPLETED" && p.CasesRecorded == 36 && p.ExecutionSettled
	})
	reuseJob := generateSequence(t, ctx, db, "resource-reuse-linux", reuse)
	wait(t, ctx, 17*time.Second, func() bool {
		p, e := aggregation.New(db).Progress(ctx, reuseJob)
		must(t, e)
		return p.Status == "COMPLETED" && p.CasesRecorded == 6
	})
	type sample struct {
		Env, Ordinal, Resource, Token, Start, End int64
		ObservedStart, ObservedEnd                int64
		OperationStart, Cleaned                   int64
		Launch, Volume                            string
	}
	var records []sample
	rows, err := db.QueryContext(ctx, `SELECT u.environment_run_id,u.version_ordinal,a.resource_id,a.resource_fencing_token,r.started_us,
 JSON_EXTRACT(CAST(r.result_body AS CHAR),'$.EndedUS'),g.launch_id,rc.volume_id,
 TIMESTAMPDIFF(MICROSECOND,'1970-01-01',op.started_at),TIMESTAMPDIFF(MICROSECOND,'1970-01-01',op.cleaned_at)
 FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id JOIN execution_start_grants g ON g.attempt_id=a.id
 JOIN execution_reports r ON r.attempt_id=a.id AND r.report_seq=1 JOIN execution_receipts rc ON rc.attempt_id=a.id
 JOIN controlled_resource_operations op ON op.attempt_id=a.id AND op.launch_id=g.launch_id
 JOIN resource_safety_settlements p ON p.attempt_id=a.id WHERE u.job_id=? ORDER BY u.environment_run_id,u.version_ordinal`, job)
	must(t, err)
	for rows.Next() {
		var x sample
		must(t, rows.Scan(&x.Env, &x.Ordinal, &x.Resource, &x.Token, &x.Start, &x.End, &x.Launch, &x.Volume, &x.OperationStart, &x.Cleaned))
		records = append(records, x)
	}
	must(t, rows.Err())
	must(t, rows.Close())
	if len(records) != 18 {
		t.Fatal(len(records))
	}
	for i := range records {
		x := &records[i]
		if x.Token != 1 || x.Start >= x.End {
			t.Fatal(x)
		}
		for file, target := range map[string]*int64{"start_ns": &x.ObservedStart, "end_ns": &x.ObservedEnd} {
			raw, err := os.ReadFile(filepath.Join(dir, "work", x.Volume, x.Launch, file))
			must(t, err)
			*target, err = strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
			must(t, err)
		}
		raw, err := os.ReadFile(filepath.Join(dir, "work", x.Volume, x.Launch, "case-results.json"))
		must(t, err)
		if string(raw) != `["PASS","PASS"]` || x.ObservedStart >= x.ObservedEnd || x.OperationStart >= x.Cleaned {
			t.Fatal(x, string(raw))
		}
	}
	parallel := false
	for i, x := range records {
		if i > 0 && x.Env == records[i-1].Env {
			prior := records[i-1]
			if x.Ordinal != prior.Ordinal+1 || x.Resource != prior.Resource || x.Start < prior.End ||
				x.ObservedStart < prior.ObservedEnd || x.OperationStart < prior.Cleaned {
				t.Fatal(x, prior)
			}
		}
		for _, other := range records[i+1:] {
			parallel = parallel || x.Env != other.Env && x.ObservedStart < other.ObservedEnd && other.ObservedStart < x.ObservedEnd
		}
	}
	var tokens, leases int
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*),MAX(fencing_token) FROM resource_leases").Scan(&leases, &tokens))
	if !parallel || leases != 7 || tokens != 2 {
		t.Fatal(parallel, leases, tokens)
	}
	evidence(t, dir, "sequence-linux", map[string]any{"real_linux_executors": 2, "concurrent_controllers": 2, "crash_windows": windows,
		"parallel_environments": parallel, "records": records, "resource_allocations_including_reuse": leases, "maximum_token": tokens})
	sequenceLinuxAbnormal(t, ctx, db, dir, prefix, nodes, stopPlans, orphan)
}

func sequenceLinuxAbnormal(t *testing.T, ctx context.Context, db *sql.DB, dir, prefix string, nodes []string, stops []generation.Plan, orphan generation.Plan) {
	t.Helper()
	active := func(job int64, ordinal int, node string) string {
		var work string
		wait(t, ctx, 12*time.Second, func() bool {
			var volume, launch string
			e := db.QueryRowContext(ctx, `SELECT rc.volume_id,o.launch_id FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id
 JOIN controlled_resource_operations o ON o.attempt_id=a.id JOIN execution_receipts rc ON rc.attempt_id=a.id
 WHERE u.job_id=? AND u.version_ordinal=? AND a.executor_id=? AND o.cleaned_at IS NULL`, job, ordinal, node).Scan(&volume, &launch)
			if e == sql.ErrNoRows {
				return false
			}
			must(t, e)
			work = filepath.Join(dir, "work", volume, launch)
			_, e = os.Stat(filepath.Join(work, "os.pid"))
			return e == nil
		})
		return work
	}
	query := aggregation.New(db)
	var stopsAudit []aggregation.Progress
	for ordinal, p := range stops {
		id := generateSequence(t, ctx, db, fmt.Sprintf("linux-stop-%d", ordinal), p)
		var node string
		wait(t, ctx, 8*time.Second, func() bool {
			e := db.QueryRowContext(ctx, `SELECT a.executor_id FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id
 WHERE u.job_id=? AND u.version_ordinal=0`, id).Scan(&node)
			if e == sql.ErrNoRows {
				return false
			}
			must(t, e)
			return true
		})
		active(id, ordinal, node)
		_, err := jobstop.New(db).Cancel(ctx, id, fmt.Sprintf("actual-stop-%d", ordinal), "stop running version")
		must(t, err)
		wait(t, ctx, 12*time.Second, func() bool {
			p, e := query.Progress(ctx, id)
			must(t, e)
			if p.Status != "CANCELLED" {
				return false
			}
			if p.CasesRecorded != int64(2*ordinal) || p.CasesNotRun != int64(2*(2-ordinal)) || p.CasesIncomplete != 2 {
				t.Fatal(p)
			}
			stopsAudit = append(stopsAudit, p)
			return true
		})
		var attempts int
		must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id WHERE u.job_id=?`, id).Scan(&attempts))
		if attempts != ordinal+1 {
			t.Fatal(attempts, ordinal)
		}
	}
	cat := scheduler.New(db)
	for i, k := range []string{"sequence-orphan", "sequence-healthy"} {
		r, e := cat.RegisterResource(ctx, k, controlledResource, k, nodes[i])
		must(t, e)
		must(t, cat.SetHealth(ctx, r, "HEALTHY"))
	}
	orphanJob := generateSequence(t, ctx, db, "linux-orphan-and-neighbor", orphan)
	work := active(orphanJob, 0, nodes[0])
	pid, e := os.ReadFile(filepath.Join(work, "os.pid"))
	must(t, e)
	killed, e := exec.CommandContext(ctx, "docker", "exec", prefix+"-"+nodes[0], "sh", "-ec", `kill -KILL "$(cat "/evidence/$TASKMESH_EXECUTOR_ID.pid")"`).CombinedOutput()
	if e != nil {
		t.Fatalf("executor kill: %v %s", e, killed)
	}
	// 仅缩短已死亡节点的实验资源租约，等待正式扫描按数据库时间隔离。
	expiryAt := time.Now()
	update, err := db.ExecContext(ctx, `UPDATE environment_resources r JOIN environment_runs e ON r.environment_run_id=e.id
 SET r.lease_until=TIMESTAMPADD(SECOND,2,UTC_TIMESTAMP(6))
 WHERE e.job_id=? AND e.capability='sequence-orphan' AND r.state='OCCUPIED'`, orphanJob)
	must(t, err)
	changedRows, err := update.RowsAffected()
	must(t, err)
	if changedRows != 1 {
		t.Fatal(changedRows)
	}
	wait(t, ctx, 8*time.Second, func() bool {
		var quarantined bool
		must(t, db.QueryRowContext(ctx, `SELECT r.state='QUARANTINED' AND r.lease_until<=UTC_TIMESTAMP(6)
 FROM environment_resources r JOIN environment_runs e ON r.environment_run_id=e.id
 WHERE e.job_id=? AND e.capability='sequence-orphan'`, orphanJob).Scan(&quarantined))
		return quarantined
	})
	quarantineDelay := time.Since(expiryAt)
	wait(t, ctx, 20*time.Second, func() bool {
		var expired bool
		must(t, db.QueryRowContext(ctx, "SELECT lease_until<=UTC_TIMESTAMP(6) FROM executor_nodes WHERE id=?", nodes[0]).Scan(&expired))
		return expired
	})
	alive, e := exec.CommandContext(ctx, "docker", "exec", prefix+"-"+nodes[0], "sh", "-ec", `kill -0 "$1"`, "probe", strings.TrimSpace(string(pid))).CombinedOutput()
	if e != nil {
		t.Fatalf("orphan no longer present: %v %s", e, alive)
	}
	var healthy, held, suffix int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM environment_runs WHERE job_id=? AND capability='sequence-healthy' AND status='COMPLETED'`, orphanJob).Scan(&healthy))
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM environment_runs e JOIN environment_resources r ON r.environment_run_id=e.id
 WHERE e.job_id=? AND e.capability='sequence-orphan' AND r.state IN ('OCCUPIED','QUARANTINED')`, orphanJob).Scan(&held))
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_units u JOIN environment_runs e ON e.id=u.environment_run_id
 WHERE u.job_id=? AND e.capability='sequence-orphan' AND u.version_ordinal>0 AND u.current_attempt_id IS NOT NULL`, orphanJob).Scan(&suffix))
	p, e := query.Progress(ctx, orphanJob)
	must(t, e)
	if healthy != 1 || held != 1 || suffix != 0 || p.ExecutionSettled || p.Status == "COMPLETED" {
		t.Fatal(healthy, held, suffix, p)
	}
	evidence(t, dir, "sequence-linux-abnormal", map[string]any{"actual_stops": stopsAudit, "orphan_process_alive": true, "orphan_holding": held,
		"orphan_successor_attempts": suffix, "healthy_neighbor_completed": healthy, "job": p,
		"isolated_resource_lease_seconds": 2, "resource_quarantined_after_ms": quarantineDelay.Milliseconds()})
}
