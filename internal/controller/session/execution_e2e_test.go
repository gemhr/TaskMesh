package session

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
)

func TestCommandExecutionE2E(t *testing.T) {
	if os.Getenv("TASKMESH_WP3_LINUX") != "1" {
		t.Skip("requires isolated Linux executor")
	}
	_, db, dir := real(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	_, port, err := net.SplitHostPort(os.Getenv("TASKMESH_GRPC_ADDR"))
	must(t, err)
	server := spawn(t, ctx, dir, "wp3-controller", "controller", "TASKMESH_GRPC_ADDR=0.0.0.0:"+port)
	server.ready(t, ctx, `"msg":"service_started"`)
	conn, err := broker.Dial(ctx, 3*time.Second)
	must(t, err)
	defer conn.CloseDeadline(time.Now().Add(time.Second))
	ch, err := conn.Channel()
	must(t, err)
	must(t, os.WriteFile(filepath.Join(dir, "asset.sh"), []byte("#!/bin/sh\nset -eu\ntest -z \"${TASKMESH_AMQP_PASSWORD-}\"\nprintf '%s\\n' \"$TASKMESH_LAUNCH_ID\" >> effect.txt\necho worked\nif [ \"$1\" = long ]; then sleep 61; fi\nif [ \"$1\" = outage ]; then touch outage.started; sleep 7; fi\nif [ \"$1\" = orphan ]; then echo $$ > parent.pid; sleep 55 & child=$!; echo $child > child.pid; wait $child; fi\nif [ \"$1\" = fail ]; then exit 7; fi\n"), 0600))
	type entry struct {
		Executable     string
		Args           []string
		TimeoutSeconds int
	}
	assets := map[string]map[int]entry{}
	nodes := []string{"wp3-linux-a", "wp3-linux-b"}
	for _, id := range nodes {
		plan := generation.Plan{ExecutorID: id}
		for i := range 12 {
			plan.Items = append(plan.Items, fmt.Sprint(i+1))
		}
		encoded, err := json.Marshal(plan)
		must(t, err)
		key := fmt.Sprintf("%x", sha256.Sum256(encoded))
		assets[key] = map[int]entry{}
		for i := range plan.Items {
			arg := "pass"
			if i%4 == 0 {
				arg = "fail"
			}
			assets[key][i] = entry{"asset.sh", []string{arg}, 10}
		}
		_, err = broker.Declare(ch, id)
		must(t, err)
	}
	faultPlan := generation.Plan{ExecutorID: nodes[0], Items: []string{"1"}}
	raw, err := json.Marshal(faultPlan)
	must(t, err)
	assets[fmt.Sprintf("%x", sha256.Sum256(raw))] = map[int]entry{0: {"asset.sh", []string{"orphan"}, 75}}
	encodedLong, err := json.Marshal(generation.Plan{ExecutorID: nodes[1], Items: []string{"1"}})
	must(t, err)
	assets[fmt.Sprintf("%x", sha256.Sum256(encodedLong))] = map[int]entry{0: {"asset.sh", []string{"long"}, 85}}
	recoveryPlan := generation.Plan{ExecutorID: nodes[1], Items: []string{"report-recovery-a", "report-recovery-b", "report-recovery-before-send"}}
	recoveryBody, err := json.Marshal(recoveryPlan)
	must(t, err)
	assets[fmt.Sprintf("%x", sha256.Sum256(recoveryBody))] = map[int]entry{
		0: {"asset.sh", []string{"pass"}, 10},
		1: {"asset.sh", []string{"orphan"}, 1},
		2: {"asset.sh", []string{"pass"}, 10},
	}
	outagePlan := generation.Plan{ExecutorID: nodes[1], Items: []string{"stage7-wp3-live-outage"}}
	outageBody, err := json.Marshal(outagePlan)
	must(t, err)
	assets[fmt.Sprintf("%x", sha256.Sum256(outageBody))] = map[int]entry{0: {"asset.sh", []string{"outage"}, 20}}
	evidence(t, dir, "assets", assets)
	start := time.Now()
	names := map[string]string{}
	for _, id := range nodes {
		name := strings.TrimSuffix(os.Getenv("TASKMESH_SESSION_BROKER"), "-rabbitmq-1") + "-" + id
		names[id] = name
		network := strings.TrimSuffix(os.Getenv("TASKMESH_SESSION_BROKER"), "-rabbitmq-1") + "_default"
		cmd := exec.CommandContext(ctx, "docker", "run", "-d", "--init", "--name", name, "--network", network, "--mount", "type=bind,src="+dir+",dst=/evidence",
			"-e", "TASKMESH_CONTROLLER_TARGET=host.docker.internal:"+port, "-e", "TASKMESH_AMQP_ADDR=rabbitmq:5672",
			"-e", "TASKMESH_AMQP_USER="+os.Getenv("TASKMESH_AMQP_USER"), "-e", "TASKMESH_AMQP_PASSWORD="+os.Getenv("TASKMESH_AMQP_PASSWORD"),
			"-e", "TASKMESH_EXECUTOR_ID="+id, "-e", "TASKMESH_JOURNAL_PATH=/evidence/"+id+".sqlite",
			"-e", "TASKMESH_EXECUTION_ROOT=/evidence/work-"+id, "-e", "TASKMESH_EXECUTION_ASSETS=/tmp/assets.json", "-e", "TASKMESH_EXECUTION_SLOTS=4",
			"python:3.12.6-slim", "/bin/sh", "-ec", "cp /evidence/executor-linux /tmp/executor; cp /evidence/assets.json /evidence/asset.sh /tmp/; chmod +x /tmp/executor /tmp/asset.sh; /tmp/executor & echo $! > /evidence/$TASKMESH_EXECUTOR_ID.pid; wait $! || :; exec sleep infinity")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, output)
		}
		t.Cleanup(func() {
			output, _ := exec.Command("docker", "logs", name).CombinedOutput()
			_ = os.WriteFile(filepath.Join(dir, id+".log"), output, 0600)
			_, _ = exec.Command("docker", "rm", "-f", name).CombinedOutput()
		})
		wait(t, ctx, 12*time.Second, func() bool {
			var n int
			return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM executor_nodes WHERE id=?", id).Scan(&n) == nil && n == 1
		})
	}
	jobIDs := map[string]int64{}
	for _, id := range nodes {
		jobIDs[id] = planCommands(t, ctx, db, id, id, 12)
	}
	pool, err := broker.NewPublishPool(ctx, broker.PoolConfig{Connections: 1, Channels: 1, Window: 16, GlobalWindow: 16, ConfirmTimeout: 5 * time.Second, IOTimeout: 5 * time.Second})
	must(t, err)
	defer pool.Close(ctx)
	dispatchCfg := outbox.DefaultDispatchConfig("wp3-linux")
	dispatchCfg.StopWhenIdle = true
	d, err := outbox.NewDispatcher(outbox.New(db), pool, dispatchCfg)
	must(t, err)
	stats, err := d.Run(ctx)
	must(t, err)
	if stats.Published != 24 {
		t.Fatal(stats)
	}
	counts := map[string]int{}
	var auditRows []map[string]any
	for _, id := range nodes {
		wait(t, ctx, 20*time.Second, func() bool {
			cmd := exec.CommandContext(ctx, "docker", "exec", names[id], "python", "-c",
				"import sqlite3,sys; c=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); print(c.execute(\"select count(*) from journal_receipts where state='DONE'\").fetchone()[0])", id)
			raw, e := cmd.CombinedOutput()
			return e == nil && strings.TrimSpace(string(raw)) == "12"
		})
		output, err := exec.CommandContext(ctx, "docker", "exec", names[id], "python", "-c",
			"import sqlite3,sys; c=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); d=sqlite3.connect('/evidence/'+sys.argv[1]+'-snapshot.sqlite'); c.backup(d); d.close()", id).CombinedOutput()
		if err != nil {
			t.Fatalf("%v %s", err, output)
		}
		local, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, id+"-snapshot.sqlite"), ExecutorID: id})
		must(t, err)
		rows, err := local.ConfirmedResults(ctx, 0, 32)
		must(t, err)
		snapshot, err := sql.Open("sqlite", filepath.Join(dir, id+"-snapshot.sqlite"))
		must(t, err)
		defer snapshot.Close()
		for _, x := range rows {
			launch, body, digest, err := local.ExecutionEvidence(ctx, x.Seq)
			must(t, err)
			if got := sha256.Sum256(body); fmt.Sprintf("%x", got) != fmt.Sprintf("%x", digest) {
				t.Fatal("result digest", x.Seq)
			}
			var result journal.ExecutionResult
			must(t, json.Unmarshal(body, &result))
			if !result.GroupStopped {
				t.Fatal(result)
			}
			var center, volume, stamp string
			var unit, epoch, original, accepted, reportSeq, job int64
			var conclusion, centerTarget, outboxState string
			var outBody, centerDigest, centerResult, centerResultDigest, centerReportDigest, localReportDigest []byte
			must(t, db.QueryRowContext(ctx, `SELECT g.launch_id,r.volume_id,a.status,a.execution_unit_id,a.executor_session_epoch,o.envelope,r.body_digest,
    t8.result_body,t8.result_digest,t8.digest,t8.report_seq,t8.original_epoch,t8.accepted_epoch,t8.conclusion,u.job_id,a.executor_id,o.status
    FROM execution_start_grants g JOIN execution_attempts a ON a.id=g.attempt_id JOIN execution_units u ON u.current_attempt_id=a.id
    JOIN execution_receipts r USING(attempt_id) JOIN execution_reports t8 ON t8.attempt_id=a.id JOIN outbox_events o USING(message_id) WHERE r.message_id=?`, x.Envelope.MessageID).
				Scan(&center, &volume, &stamp, &unit, &epoch, &outBody, &centerDigest, &centerResult, &centerResultDigest, &centerReportDigest, &reportSeq, &original, &accepted, &conclusion, &job, &centerTarget, &outboxState))
			must(t, snapshot.QueryRowContext(ctx, "SELECT report_digest FROM journal_reporting WHERE seq=? AND acknowledged_us IS NOT NULL", x.Seq).Scan(&localReportDigest))
			commandSHA := sha256.Sum256(outBody)
			if center != launch || volume != local.VolumeID() || stamp != "FINISHED" || conclusion != stamp ||
				unit != x.Envelope.UnitID || epoch != x.Envelope.Epoch || original != epoch || accepted != original ||
				job != x.Envelope.ManifestID || centerTarget != id || outboxState != "PUBLISHED" || reportSeq != 1 ||
				!bytes.Equal(outBody, x.Body) || !bytes.Equal(centerDigest, x.Digest) || !bytes.Equal(commandSHA[:], centerDigest) ||
				!bytes.Equal(centerResult, body) || !bytes.Equal(centerResultDigest, digest) || !bytes.Equal(centerReportDigest, localReportDigest) {
				t.Fatal(x.Envelope, center, launch)
			}
			effect, err := os.ReadFile(filepath.Join(dir, "work-"+id, volume, launch, "effect.txt"))
			must(t, err)
			if string(effect) != launch+"\n" {
				t.Fatal(string(effect), launch)
			}
			wantExit := 0
			if result.Outcome == "EXIT_FAILED" {
				wantExit = 7
			}
			if result.ExitCode != wantExit {
				t.Fatal(launch, result)
			}
			auditRows = append(auditRows, map[string]any{"job": job, "unit": unit, "attempt": x.Envelope.AttemptID, "message_id": x.Envelope.MessageID,
				"executor": id, "volume": volume, "original_epoch": original, "accepted_epoch": accepted, "launch_id": launch, "outcome": result.Outcome,
				"exit_code": result.ExitCode, "command_sha256": fmt.Sprintf("%x", centerDigest), "result_sha256": fmt.Sprintf("%x", digest),
				"report_sha256": fmt.Sprintf("%x", centerReportDigest), "local_state": x.State, "attempt_status": stamp, "effect_count": 1})
			counts[result.Outcome]++
		}
		must(t, snapshot.Close())
		must(t, local.Close())
		checkQueue(t, ctx, "taskmesh.executor."+id+".commands.v1", 0, 0)
	}
	if counts["SUCCESS"] != 18 || counts["EXIT_FAILED"] != 6 {
		t.Fatal(counts)
	}
	evidence(t, dir, "wp4-e2e-audit", auditRows)
	projected := map[string]aggregation.Progress{}
	for id, job := range jobIDs {
		snapshot, err := aggregation.New(db).Progress(ctx, job)
		must(t, err)
		if !snapshot.GenerationComplete || snapshot.ExecutionSettled || snapshot.SettledResults != 12 || snapshot.Success != 9 || snapshot.Failed != 3 || snapshot.SafetyPending != 12 {
			t.Fatal(snapshot)
		}
		projected[id] = snapshot
	}
	evidence(t, dir, "wp3-job-projection", projected)
	evidence(t, dir, "wp3-e2e", map[string]any{"jobs": 2, "executors": 2, "slots_per_executor": 4, "unique_launches": 24, "results": counts, "elapsed_ms": time.Since(start).Milliseconds()})
	id := nodes[0]
	planCommands(t, ctx, db, id, "wp3-orphan", 1)
	planCommands(t, ctx, db, nodes[1], "wp3-long", 1)
	var initialLease string
	must(t, db.QueryRowContext(ctx, "SELECT CAST(lease_until AS CHAR) FROM executor_nodes WHERE id=?", nodes[1]).Scan(&initialLease))
	longStart := time.Now()
	replayCfg := outbox.DefaultDispatchConfig("wp3-orphan")
	replayCfg.StopWhenIdle = true
	replay, err := outbox.NewDispatcher(outbox.New(db), pool, replayCfg)
	must(t, err)
	receiptStats, err := replay.Run(ctx)
	must(t, err)
	if receiptStats.Published != 2 {
		t.Fatal(receiptStats)
	}
	var childPath, parentPath string
	wait(t, ctx, 12*time.Second, func() bool {
		paths, _ := filepath.Glob(filepath.Join(dir, "work-"+id, "*", "*", "child.pid"))
		if len(paths) != 1 {
			return false
		}
		childPath = paths[0]
		parentPath = filepath.Join(filepath.Dir(childPath), "parent.pid")
		return true
	})
	runDocker := func(args ...string) []byte {
		t.Helper()
		raw, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, raw)
		}
		return raw
	}
	readPID := func(path string) string {
		t.Helper()
		raw, err := os.ReadFile(path)
		must(t, err)
		return strings.TrimSpace(string(raw))
	}
	executorPID := readPID(filepath.Join(dir, id+".pid"))
	parentPID, childPID := readPID(parentPath), readPID(childPath)
	pre := runDocker("exec", names[id], "python", "-c", "import os,sys; print([open('/proc/'+i+'/stat').read().strip() for i in sys.argv[1:]])", executorPID, parentPID, childPID)
	runDocker("exec", names[id], "python", "-c", "import os,signal,sys; pid=int(sys.argv[1]); assert os.readlink('/proc/'+str(pid)+'/exe')=='/tmp/executor'; os.kill(pid,signal.SIGKILL)", executorPID)
	post := runDocker("exec", names[id], "python", "-c", "import sys; print([open('/proc/'+i+'/stat').read().strip() for i in sys.argv[1:]])", parentPID, childPID)
	runDocker("exec", "-d", names[id], "/bin/sh", "-c", "/tmp/executor > /evidence/wp3-restart.log 2>&1")
	wait(t, ctx, 32*time.Second, func() bool {
		var epoch int64
		if db.QueryRowContext(ctx, "SELECT session_epoch FROM executor_nodes WHERE id=?", id).Scan(&epoch) != nil || epoch != 2 {
			return false
		}
		raw, err := exec.CommandContext(ctx, "docker", "exec", names[id], "python", "-c",
			"import sqlite3,sys; d=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); print(d.execute(\"select count(*) from journal_receipts j join journal_execution e using(seq) where j.state='UNCERTAIN' and e.reconcile_view='OBSERVE_ONLY'\").fetchone()[0])", id).CombinedOutput()
		return err == nil && strings.TrimSpace(string(raw)) == "1"
	})
	after := runDocker("exec", names[id], "python", "-c", "import sqlite3,sys; c=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); print(c.execute('select state,count(*) from journal_receipts group by state').fetchall()); assert c.execute(\"select count(*) from journal_receipts where state='DONE'\").fetchone()[0]==12", id)
	// 重投已经完成的合法旧消息，要求先持久保存中心核对再 ACK，结果及副作用保持原样。
	var historicalMessage, historicalLaunch string
	var historicalBody []byte
	must(t, db.QueryRowContext(ctx, `SELECT r.message_id,g.launch_id,o.envelope
 FROM execution_receipts r JOIN execution_start_grants g USING(attempt_id)
 JOIN outbox_events o USING(message_id) JOIN execution_attempts a ON a.id=r.attempt_id
 JOIN execution_units u ON u.id=a.execution_unit_id JOIN manifests m ON m.job_id=u.job_id
 WHERE a.executor_id=? AND u.job_id=(SELECT MIN(u2.job_id) FROM execution_units u2
 JOIN execution_attempts a2 ON a2.id=u2.current_attempt_id WHERE a2.executor_id=?)
 ORDER BY r.message_id LIMIT 1`, id, id).Scan(&historicalMessage, &historicalLaunch, &historicalBody))
	redelivery, err := pool.Submit(ctx, broker.PublishRequest{MessageID: historicalMessage, Exchange: broker.Exchange, RoutingKey: id, Body: historicalBody})
	must(t, err)
	select {
	case result := <-redelivery:
		if result.Status != broker.Routed {
			t.Fatal(result)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	checkQueue(t, ctx, "taskmesh.executor."+id+".commands.v1", 0, 0)
	historical := runDocker("exec", names[id], "python", "-c",
		"import sqlite3,sys; c=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); old=sqlite3.connect('file:/evidence/'+sys.argv[1]+'-snapshot.sqlite?immutable=1',uri=True); q='select j.state,j.body,j.digest,x.launch_id,x.result,x.result_digest from journal_receipts j join journal_execution x using(seq) where j.message_id=?'; row=c.execute(q,(sys.argv[2],)).fetchone(); assert row==old.execute(q,(sys.argv[2],)).fetchone() and row[0]=='DONE' and row[3]==sys.argv[3]; print(c.execute('select historical,reconcile_view from journal_receipts j join journal_control c using(seq) join journal_execution x using(seq) where j.message_id=?',(sys.argv[2],)).fetchone()); assert c.execute('select historical,reconcile_view from journal_receipts j join journal_control c using(seq) join journal_execution x using(seq) where j.message_id=?',(sys.argv[2],)).fetchone()==(1,'OBSERVE_ONLY')", id, historicalMessage, historicalLaunch)
	existingEffects, err := filepath.Glob(filepath.Join(dir, "work-"+id, "*", "*", "effect.txt"))
	must(t, err)
	if len(existingEffects) != 13 {
		t.Fatal(existingEffects)
	}
	for _, path := range existingEffects {
		effect, err := os.ReadFile(path)
		must(t, err)
		if string(effect) != filepath.Base(filepath.Dir(path))+"\n" {
			t.Fatal(path, string(effect))
		}
	}
	evidence(t, dir, "wp4-historical-result-redelivery", map[string]any{"message_id": historicalMessage, "launch_id": historicalLaunch, "disposition": string(historical), "effects": len(existingEffects), "ready": 0, "unacked": 0})
	evidence(t, dir, "wp3-linux-crash", map[string]any{"signal": "SIGKILL executor only", "executor_pid": executorPID, "parent_pid": parentPID,
		"child_pid": childPID, "before_proc": string(pre), "after_proc": string(post), "journal_states": string(after), "epoch": 2})
	longNode := nodes[1]
	wait(t, ctx, 76*time.Second, func() bool {
		raw, err := exec.CommandContext(ctx, "docker", "exec", names[longNode], "python", "-c",
			"import sqlite3,sys; d=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); print(d.execute(\"select count(*) from journal_receipts where state='DONE'\").fetchone()[0])", longNode).CombinedOutput()
		return err == nil && strings.TrimSpace(string(raw)) == "13"
	})
	var lastLease string
	var epoch int64
	must(t, db.QueryRowContext(ctx, "SELECT CAST(lease_until AS CHAR),session_epoch FROM executor_nodes WHERE id=?", longNode).Scan(&lastLease, &epoch))
	elapsed := time.Since(longStart)
	if elapsed < 60*time.Second || epoch != 1 || lastLease <= initialLease {
		t.Fatal(elapsed, epoch, initialLease, lastLease)
	}
	evidence(t, dir, "wp3-long", map[string]any{"elapsed_ms": elapsed.Milliseconds(), "epoch": epoch, "lease_before": initialLease, "lease_after": lastLease})

	// 两个正式命令分别在中心和本地注入持久确认失败。
	gen := generation.New(db)
	recoveryJob, err := gen.Accept(ctx, "stage7-wp2", "recovery", recoveryPlan)
	must(t, err)
	must(t, gen.Initialize(ctx, recoveryJob, recoveryPlan, 3))
	_, err = gen.GenerateJob(ctx, nil, recoveryJob, generation.PipelineOptions{Workers: 1, QueueCapacity: 1, Lease: time.Minute})
	must(t, err)
	var missing, committed, beforeSend int64
	must(t, db.QueryRowContext(ctx, "SELECT current_attempt_id FROM execution_units WHERE job_id=? AND plan_key=0", recoveryJob).Scan(&missing))
	must(t, db.QueryRowContext(ctx, "SELECT current_attempt_id FROM execution_units WHERE job_id=? AND plan_key=1", recoveryJob).Scan(&committed))
	must(t, db.QueryRowContext(ctx, "SELECT current_attempt_id FROM execution_units WHERE job_id=? AND plan_key=2", recoveryJob).Scan(&beforeSend))
	_, err = db.ExecContext(ctx, fmt.Sprintf("ALTER TABLE execution_reports ADD CONSTRAINT wp2_block_first CHECK(attempt_id<>%d)", missing))
	must(t, err)
	sqlite := func(code string, args ...string) []byte {
		t.Helper()
		return runDocker(append([]string{"exec", names[longNode], "python", "-c", code, longNode}, args...)...)
	}
	sqlite("import sqlite3,sys; c=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); c.executescript(\"CREATE TRIGGER wp2_block_confirm BEFORE UPDATE OF state ON journal_receipts WHEN NEW.state='DONE' AND NEW.message_id='execute-\"+sys.argv[2]+\"' BEGIN SELECT RAISE(ABORT,'fixture local confirm reject'); END;\"); c.close()", fmt.Sprint(committed))
	sqlite("import sqlite3,sys; c=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); c.executescript(\"CREATE TRIGGER wp2_no_first_send AFTER UPDATE OF state ON journal_receipts WHEN NEW.state='REPORT_PENDING' AND NEW.message_id='execute-\"+sys.argv[2]+\"' BEGIN INSERT INTO journal_reporting(seq,next_us) VALUES(NEW.seq,9000000000000000); END;\"); c.close()", fmt.Sprint(beforeSend))
	recoveryDispatch := outbox.DefaultDispatchConfig("wp2-recovery")
	recoveryDispatch.StopWhenIdle = true
	sender, err := outbox.NewDispatcher(outbox.New(db), pool, recoveryDispatch)
	must(t, err)
	sent, err := sender.Run(ctx)
	must(t, err)
	if sent.Published != 3 {
		t.Fatal(sent)
	}
	wait(t, ctx, 15*time.Second, func() bool {
		var n int
		if db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_reports WHERE attempt_id IN (?,?,?)", missing, committed, beforeSend).Scan(&n) != nil || n != 1 {
			return false
		}
		raw := sqlite("import sqlite3,sys; d=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); print(d.execute(\"select count(*) from journal_receipts j join journal_reporting p using(seq) where j.state='REPORT_PENDING' and j.message_id in (?,?) and p.failures>0\",('execute-'+sys.argv[2],'execute-'+sys.argv[3])).fetchone()[0])", fmt.Sprint(missing), fmt.Sprint(committed))
		unattempted := sqlite("import sqlite3,sys; d=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); print(d.execute(\"select count(*) from journal_receipts j join journal_reporting p using(seq) where j.state='REPORT_PENDING' and j.message_id=? and p.failures=0 and p.next_us=9000000000000000\",('execute-'+sys.argv[2],)).fetchone()[0])", fmt.Sprint(beforeSend))
		return strings.TrimSpace(string(raw)) == "2" && strings.TrimSpace(string(unattempted)) == "1"
	})
	const originalEvidence = "import sqlite3,sys,json; d=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); print(json.dumps(d.execute(\"select j.message_id,j.epoch,x.launch_id,x.session_instance,hex(x.result),hex(x.result_digest) from journal_receipts j join journal_execution x using(seq) where j.message_id in (?,?,?) order by j.message_id\",('execute-'+sys.argv[2],'execute-'+sys.argv[3],'execute-'+sys.argv[4])).fetchall()))"
	beforeRecovery := sqlite(originalEvidence, fmt.Sprint(missing), fmt.Sprint(committed), fmt.Sprint(beforeSend))
	bpid := readPID(filepath.Join(dir, longNode+".pid"))
	runDocker("exec", names[longNode], "python", "-c", "import os,signal,sys; p=int(sys.argv[1]); assert os.readlink('/proc/'+str(p)+'/exe')=='/tmp/executor'; os.kill(p,signal.SIGKILL)", bpid)
	server.kill(t)
	sqlite("import sqlite3,sys; c=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); c.execute('DROP TRIGGER wp2_no_first_send'); c.execute('UPDATE journal_reporting SET next_us=0 WHERE next_us=9000000000000000'); c.commit(); c.close()")
	sqlite("import sqlite3,sys; c=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); c.execute('DROP TRIGGER wp2_block_confirm'); c.close()")
	_, err = db.ExecContext(ctx, "ALTER TABLE execution_reports DROP CHECK wp2_block_first")
	must(t, err)
	controller2 := spawn(t, ctx, dir, "wp2-controller-restart", "controller", "TASKMESH_GRPC_ADDR=0.0.0.0:"+port)
	controller2.ready(t, ctx, `"msg":"service_started"`)
	runDocker("exec", "-d", names[longNode], "/bin/sh", "-c", "/tmp/executor > /evidence/wp2-result-restart.log 2>&1 & echo $! > /evidence/wp3-live.pid; wait $!")
	wait(t, ctx, 35*time.Second, func() bool {
		raw := sqlite("import sqlite3,sys; d=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); print(d.execute(\"select count(*) from journal_receipts j join journal_reporting p using(seq) where j.state='DONE' and j.message_id in (?,?,?) and length(p.report_digest)=32\",('execute-'+sys.argv[2],'execute-'+sys.argv[3],'execute-'+sys.argv[4])).fetchone()[0])", fmt.Sprint(missing), fmt.Sprint(committed), fmt.Sprint(beforeSend))
		return strings.TrimSpace(string(raw)) == "3"
	})
	afterRecovery := sqlite(originalEvidence, fmt.Sprint(missing), fmt.Sprint(committed), fmt.Sprint(beforeSend))
	if string(beforeRecovery) != string(afterRecovery) {
		t.Fatal("result evidence changed after recovery")
	}
	var newAccepted, oldAccepted int64
	var launch1, launch2, launch3, timeoutOutcome string
	var firstSendEpoch int64
	must(t, db.QueryRowContext(ctx, "SELECT accepted_epoch,launch_id FROM execution_reports WHERE attempt_id=? AND original_epoch=1", missing).Scan(&newAccepted, &launch1))
	must(t, db.QueryRowContext(ctx, "SELECT accepted_epoch,launch_id,JSON_UNQUOTE(JSON_EXTRACT(CAST(result_body AS CHAR),'$.Outcome')) FROM execution_reports WHERE attempt_id=? AND original_epoch=1", committed).Scan(&oldAccepted, &launch2, &timeoutOutcome))
	if newAccepted != 2 || oldAccepted != 1 || timeoutOutcome != "TIMEOUT" {
		t.Fatal(newAccepted, oldAccepted, timeoutOutcome)
	}
	must(t, db.QueryRowContext(ctx, "SELECT accepted_epoch,launch_id FROM execution_reports WHERE attempt_id=? AND original_epoch=1", beforeSend).Scan(&firstSendEpoch, &launch3))
	if firstSendEpoch != 2 {
		t.Fatal(firstSendEpoch)
	}
	for _, launch := range []string{launch1, launch2, launch3} {
		var volume string
		must(t, db.QueryRowContext(ctx, "SELECT volume_id FROM executor_bindings WHERE executor_id=?", longNode).Scan(&volume))
		contents, err := os.ReadFile(filepath.Join(dir, "work-"+longNode, volume, launch, "effect.txt"))
		must(t, err)
		if string(contents) != launch+"\n" {
			t.Fatal(string(contents))
		}
	}
	evidence(t, dir, "wp2-reporter-recovery", map[string]any{"controller_pid_before": server.cmd.Process.Pid, "controller_pid_after": controller2.cmd.Process.Pid,
		"executor_sigkill_pid": bpid, "first_accepted_epoch": newAccepted, "replayed_accepted_epoch": oldAccepted, "old_epoch": 1,
		"timeout_result": timeoutOutcome, "center_precommit_failure_attempt": missing, "local_confirm_failure_attempt": committed,
		"original_evidence_unchanged": true, "effect_count_per_attempt": 1, "local_done": 3, "before_first_send_attempt": beforeSend, "before_first_send_accepted_epoch": firstSendEpoch})
	if strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage7-wp3-") {
		outageJob, err := gen.Accept(ctx, "stage7-wp3", "live-outage", outagePlan)
		must(t, err)
		must(t, gen.Initialize(ctx, outageJob, outagePlan, 1))
		_, err = gen.GenerateJob(ctx, nil, outageJob, generation.PipelineOptions{Workers: 1, QueueCapacity: 1, Lease: time.Minute})
		must(t, err)
		var attempt int64
		must(t, db.QueryRowContext(ctx, "SELECT current_attempt_id FROM execution_units WHERE job_id=?", outageJob).Scan(&attempt))
		outageDispatch := outbox.DefaultDispatchConfig("wp3-live-outage")
		outageDispatch.StopWhenIdle = true
		sender, err := outbox.NewDispatcher(outbox.New(db), pool, outageDispatch)
		must(t, err)
		sent, err := sender.Run(ctx)
		must(t, err)
		if sent.Published != 1 {
			t.Fatal(sent)
		}
		wait(t, ctx, 12*time.Second, func() bool {
			files, _ := filepath.Glob(filepath.Join(dir, "work-"+longNode, "*", "*", "outage.started"))
			return len(files) == 1
		})
		pid := readPID(filepath.Join(dir, "wp3-live.pid"))
		offline := time.Now()
		controller2.kill(t)
		pending := func() bool {
			raw := sqlite("import sqlite3,sys; d=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); print(d.execute(\"select state from journal_receipts where message_id=?\",('execute-'+sys.argv[2],)).fetchone()[0])", fmt.Sprint(attempt))
			return strings.TrimSpace(string(raw)) == "REPORT_PENDING"
		}
		wait(t, ctx, 18*time.Second, pending)
		wait(t, ctx, 24*time.Second, func() bool {
			raw := runDocker("exec", names[longNode], "python", "-c", "import os,sys; print(os.path.exists('/proc/'+sys.argv[1]+'/exe'))", pid)
			return strings.TrimSpace(string(raw)) == "False"
		})
		offlineDuration := time.Since(offline)
		if !pending() {
			t.Fatal("pending result lost after authority expiry")
		}
		var missingCenter int
		must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_reports WHERE attempt_id=?", attempt).Scan(&missingCenter))
		if missingCenter != 0 {
			t.Fatal(missingCenter)
		}
		controller3 := spawn(t, ctx, dir, "wp3-live-controller-restored", "controller", "TASKMESH_GRPC_ADDR=0.0.0.0:"+port)
		controller3.ready(t, ctx, `"msg":"service_started"`)
		runDocker("exec", "-d", names[longNode], "/bin/sh", "-c", "/tmp/executor > /evidence/wp3-live-restored.log 2>&1")
		wait(t, ctx, 28*time.Second, func() bool {
			raw := sqlite("import sqlite3,sys; d=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite'); print(d.execute(\"select state from journal_receipts where message_id=?\",('execute-'+sys.argv[2],)).fetchone()[0])", fmt.Sprint(attempt))
			return strings.TrimSpace(string(raw)) == "DONE"
		})
		var original, reporting int64
		var runID, volume string
		must(t, db.QueryRowContext(ctx, `SELECT e.original_epoch,e.accepted_epoch,e.launch_id,b.volume_id FROM execution_reports e
 JOIN execution_attempts a ON a.id=e.attempt_id JOIN executor_bindings b ON b.executor_id=a.executor_id WHERE e.attempt_id=?`, attempt).Scan(&original, &reporting, &runID, &volume))
		effect, err := os.ReadFile(filepath.Join(dir, "work-"+longNode, volume, runID, "effect.txt"))
		must(t, err)
		if original != 2 || reporting != 3 || string(effect) != runID+"\n" {
			t.Fatal(original, reporting, string(effect))
		}
		evidence(t, dir, "wp3-live-outage", map[string]any{"controller_offline_ms": offlineDuration.Milliseconds(), "executor_exit_after_lease": true,
			"pending_preserved": true, "first_t8_epoch": reporting, "original_epoch": original, "one_effect": true, "attempt": attempt})
	}
}
