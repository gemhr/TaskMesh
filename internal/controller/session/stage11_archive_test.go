package session

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/history"
	"google.golang.org/protobuf/proto"
)

func archiveFingerprint(t *testing.T, ctx context.Context, db *sql.DB) (int64, string) {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT attempt_id,execution_unit_id,case_ordinal,outcome FROM (
 SELECT * FROM case_result_history UNION ALL SELECT * FROM archived_case_result_history
 ) h ORDER BY attempt_id,case_ordinal`)
	must(t, err)
	defer rows.Close()
	hash := sha256.New()
	var count, previousAttempt int64
	var previousOrdinal int
	for rows.Next() {
		var attempt, unit int64
		var ordinal int
		var outcome string
		must(t, rows.Scan(&attempt, &unit, &ordinal, &outcome))
		if attempt == previousAttempt && ordinal <= previousOrdinal {
			t.Fatal("duplicate archive identity", attempt, ordinal)
		}
		fmt.Fprintf(hash, "%d/%d/%d/%s\n", attempt, unit, ordinal, outcome)
		count++
		previousAttempt, previousOrdinal = attempt, ordinal
	}
	must(t, rows.Err())
	return count, fmt.Sprintf("%x", hash.Sum(nil))
}

func archiveTableStats(t *testing.T, ctx context.Context, db *sql.DB) map[string]any {
	t.Helper()
	_, err := db.ExecContext(ctx, `ANALYZE TABLE case_executions,case_result_history,archived_case_result_history`)
	must(t, err)
	rows, err := db.QueryContext(ctx, `SELECT TABLE_NAME,TABLE_ROWS,AVG_ROW_LENGTH,DATA_LENGTH,INDEX_LENGTH,DATA_FREE
 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()
 AND TABLE_NAME IN ('case_executions','case_result_history','archived_case_result_history')`)
	must(t, err)
	defer rows.Close()
	report := make(map[string]any)
	for rows.Next() {
		var name string
		var n, avg, data, indexes, free int64
		must(t, rows.Scan(&name, &n, &avg, &data, &indexes, &free))
		report[name] = map[string]int64{"estimated_rows": n, "avg_row_length": avg, "data_length": data, "index_length": indexes, "data_free": free}
	}
	must(t, rows.Err())
	return report
}

func TestStage11ArchiveChild(t *testing.T) {
	if os.Getenv("TASKMESH_STAGE11_ARCHIVE_CHILD") != "1" {
		t.Skip("需要归档崩溃实验的隔离子进程")
	}
	ctx, db, _ := real(t)
	_, err := history.NewArchiver(db).MoveBefore(ctx, time.Now().UTC().Add(time.Hour))
	must(t, err)
	os.Exit(89)
}

func verifyStage11Archive(t *testing.T, ctx context.Context, db *sql.DB, dir string, c pb.ExecutorControlClient, req *pb.ReportExecutionRequest, expected int64, faults bool) {
	t.Helper()
	start := time.Now()
	cutoff := time.Now().UTC().Add(time.Hour)
	a := history.NewArchiver(db)
	r := req.Report
	q := aggregation.New(db)
	samplePage := func(after int64) aggregation.CasePage {
		page, err := q.CaseHistory(ctx, r.JobId, r.ExecutionUnitId, r.AttemptId, after, 37)
		must(t, err)
		return page
	}
	container := strings.TrimSuffix(os.Getenv("TASKMESH_SESSION_BROKER"), "-rabbitmq-1") + "-mysql-1"
	runDDL := func(statement string) {
		t.Helper()
		output, err := exec.CommandContext(ctx, "docker", "exec", container, "sh", "-ec",
			`MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot "$MYSQL_DATABASE" -e "$1"`, "sql", statement).CombinedOutput()
		if err != nil {
			t.Fatalf("isolated trigger DDL: %v %s", err, output)
		}
	}
	var actions []string
	if faults {
		var hot, cold int64
		must(t, db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM case_result_history),(SELECT COUNT(*) FROM archived_case_result_history)`).Scan(&hot, &cold))
		if hot != expected || cold != 0 {
			t.Fatal("unexpected pre-upgrade placement", hot, cold)
		}
		before, hash := archiveFingerprint(t, ctx, db)
		if before != expected {
			t.Fatal("expected full WP2 hot history", before)
		}
		runDDL("DROP TABLE archived_case_result_history,case_history_archive_checkpoint")
		path := filepath.Join("migrations", "mysql", "021_case_history_archive.sql")
		migration, err := os.ReadFile(path)
		must(t, err)
		runDDL(string(migration))
		runDDL(string(migration))
		after, upgraded := archiveFingerprint(t, ctx, db)
		if after != before || hash != upgraded {
			t.Fatal("archive migration changed WP2 case history")
		}
		actions = append(actions, "populated_wp2_schema_upgrade", "migration_reapplied")
	}
	profile := func() map[string]any {
		stats := map[string]*fleetSamples{"case_history": {}, "current_units": {}, "attempt_view": {}}
		for range 100 {
			started := time.Now()
			_, err := q.CaseHistory(ctx, r.JobId, r.ExecutionUnitId, r.AttemptId, -1, 37)
			stats["case_history"].save(err, started, false)
			must(t, err)
			started = time.Now()
			_, err = q.Units(ctx, r.JobId, -1, 50)
			stats["current_units"].save(err, started, false)
			must(t, err)
			started = time.Now()
			_, err = q.Attempts(ctx, r.JobId, r.ExecutionUnitId, 0, 50)
			stats["attempt_view"].save(err, started, false)
			must(t, err)
		}
		out := make(map[string]any)
		for name, v := range stats {
			out[name] = v.record()
		}
		return out
	}
	readBefore := profile()
	first := samplePage(-1)
	if len(first.Items) != 37 || first.NextAfter == nil || *first.NextAfter != 36 || first.Items[0].Archived {
		t.Fatal(first)
	}
	n, beforeHash := archiveFingerprint(t, ctx, db)
	if n != expected {
		t.Fatal(n, expected)
	}
	before := archiveTableStats(t, ctx, db)
	counters := mysqlCounters(t, ctx, db)
	var source, cold int64
	countSample := func(wantHot, wantCold int64) {
		must(t, db.QueryRowContext(ctx, `SELECT
 (SELECT COUNT(*) FROM case_result_history WHERE attempt_id=?),
 (SELECT COUNT(*) FROM archived_case_result_history WHERE attempt_id=?)`, r.AttemptId, r.AttemptId).Scan(&source, &cold))
		if source != wantHot || cold != wantCold {
			t.Fatal("archive location", source, cold, wantHot, wantCold)
		}
	}
	if faults {
		_, err := db.ExecContext(ctx, `UPDATE case_history_archive_checkpoint SET after_attempt_id=?,through_attempt_id=? WHERE singleton=1`, r.AttemptId-1, r.AttemptId)
		must(t, err)
		batch, err := a.Move(ctx, 24*time.Hour)
		must(t, err)
		if batch.Moved != 0 {
			t.Fatal(batch)
		}
		reset := func() {
			_, err := db.ExecContext(ctx, `UPDATE case_history_archive_checkpoint SET after_attempt_id=?,through_attempt_id=? WHERE singleton=1`, r.AttemptId-1, r.AttemptId)
			must(t, err)
		}
		var env, resource, related int64
		must(t, db.QueryRowContext(ctx, `SELECT u.environment_run_id,a.resource_id,
 (SELECT MIN(b.id) FROM execution_attempts b JOIN execution_units v ON v.id=b.execution_unit_id
  WHERE v.environment_run_id=u.environment_run_id AND b.id<>a.id)
 FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id WHERE a.id=?`, r.AttemptId).Scan(&env, &resource, &related))
		// 使用独立数据库制造单因素不合格状态，逐项验证并恢复原事实。
		for _, check := range []struct {
			name, mutate, restore string
			id                    int64
		}{
			{"active_job", "UPDATE jobs SET status='ACTIVE' WHERE id=?", "UPDATE jobs SET status='COMPLETED' WHERE id=?", r.JobId},
			{"handoff", "UPDATE environment_runs SET status='HANDOFF' WHERE id=?", "UPDATE environment_runs SET status='COMPLETED' WHERE id=?", env},
			{"resource_owned", "UPDATE environment_resources SET state='OCCUPIED',lease_until=TIMESTAMPADD(SECOND,900,UTC_TIMESTAMP(6)),environment_run_id=(SELECT environment_run_id FROM execution_units WHERE id=?) WHERE id=?", "UPDATE environment_resources SET state='AVAILABLE',lease_until=NULL,environment_run_id=NULL WHERE id=?", resource},
			{"unresolved_environment_history", "UPDATE execution_safety_evidence SET decision='UNCERTAIN' WHERE attempt_id=?", "UPDATE execution_safety_evidence SET decision='RESOURCE_PENDING' WHERE attempt_id=?", related},
			{"not_settled", "CREATE TABLE test_saved_settlement AS SELECT * FROM resource_safety_settlements WHERE attempt_id=?", "INSERT INTO resource_safety_settlements SELECT * FROM test_saved_settlement WHERE attempt_id=?", r.AttemptId},
		} {
			reset()
			args := []any{check.id}
			if check.name == "resource_owned" {
				args = []any{r.ExecutionUnitId, check.id}
			}
			_, err = db.ExecContext(ctx, check.mutate, args...)
			must(t, err)
			if check.name == "not_settled" {
				_, err = db.ExecContext(ctx, "DELETE FROM resource_safety_settlements WHERE attempt_id=?", check.id)
				must(t, err)
			}
			batch, err := a.MoveBefore(ctx, cutoff)
			must(t, err)
			if batch.Moved != 0 {
				t.Fatal("ineligible case history moved", check.name, batch)
			}
			countSample(100, 0)
			_, err = db.ExecContext(ctx, check.restore, check.id)
			must(t, err)
			actions = append(actions, check.name)
		}
		reset()
		// 冲突保守停机，负例使用独立数据库中的故意损坏记录。
		_, err = db.ExecContext(ctx, `INSERT INTO archived_case_result_history SELECT attempt_id,execution_unit_id,case_ordinal,'FAIL'
 FROM case_result_history WHERE attempt_id=? AND case_ordinal=0`, r.AttemptId)
		must(t, err)
		if _, err = a.MoveBefore(ctx, cutoff); err == nil {
			t.Fatal("archive accepted conflicting history")
		}
		countSample(100, 1)
		_, err = db.ExecContext(ctx, `DELETE FROM archived_case_result_history WHERE attempt_id=?`, r.AttemptId)
		must(t, err)
		actions = append(actions, "young_history_retained", "conflict_rejected")

		runDDL(`CREATE TRIGGER wp3_archive_crash BEFORE DELETE ON case_result_history FOR EACH ROW
 SET @wp3_archive_wait=IF(OLD.case_ordinal=0 AND GET_LOCK('wp3_archive_before_commit',0),SLEEP(4),0)`)
		child := func() *exec.Cmd {
			bin, err := os.Executable()
			must(t, err)
			cmd := exec.CommandContext(ctx, bin, "-test.run=^TestStage11ArchiveChild$")
			cmd.Env = append(os.Environ(), "TASKMESH_STAGE11_ARCHIVE_CHILD=1")
			return cmd
		}
		cmd := child()
		must(t, cmd.Start())
		wait(t, ctx, 6*time.Second, func() bool {
			var lock sql.NullInt64
			return db.QueryRowContext(ctx, "SELECT IS_USED_LOCK('wp3_archive_before_commit')").Scan(&lock) == nil && lock.Valid
		})
		countSample(100, 0)
		must(t, cmd.Process.Kill())
		_ = cmd.Wait()
		runDDL("DROP TRIGGER wp3_archive_crash")
		countSample(100, 0)
		var after int64
		must(t, db.QueryRowContext(ctx, "SELECT after_attempt_id FROM case_history_archive_checkpoint").Scan(&after))
		if after != r.AttemptId-1 {
			t.Fatal("crashed transaction advanced checkpoint", after)
		}
		out, err := child().CombinedOutput()
		exit, ok := err.(*exec.ExitError)
		if !ok || exit.ExitCode() != 89 {
			t.Fatalf("commit child did not reach no-ack exit: %v %s", err, out)
		}
		countSample(0, 100)
		must(t, db.QueryRowContext(ctx, "SELECT after_attempt_id FROM case_history_archive_checkpoint").Scan(&after))
		if after != r.AttemptId {
			t.Fatal("committed transaction did not advance checkpoint", after)
		}
		batch, err = a.MoveBefore(ctx, cutoff)
		must(t, err)
		if batch.Moved != 0 {
			t.Fatal(batch)
		}
		actions = append(actions, "killed_inside_transaction", "committed_without_caller_ack", "checkpoint_resume")
	}
	readDuring := make(chan error, 1)
	readCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		for readCtx.Err() == nil {
			page, err := q.CaseHistory(readCtx, r.JobId, r.ExecutionUnitId, r.AttemptId, 36, 37)
			if readCtx.Err() != nil {
				break
			}
			if err != nil || len(page.Items) != 37 || page.Items[0].Ordinal != 37 || page.Items[36].Ordinal != 73 {
				readDuring <- fmt.Errorf("concurrent case page: %v %w", page, err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		readDuring <- nil
	}()
	moveStart := time.Now()
	var total int64
	var moves fleetSamples
	var maximum time.Duration
	if faults {
		total = 100
	}
	for total < expected {
		var batches [2]history.Batch
		started := time.Now()
		if faults {
			var failures [2]error
			var g sync.WaitGroup
			for i := range batches {
				g.Go(func() { batches[i], failures[i] = history.NewArchiver(db).MoveBefore(ctx, cutoff) })
			}
			g.Wait()
			for _, err := range failures {
				must(t, err)
			}
		} else {
			move, err := a.MoveBefore(ctx, cutoff)
			must(t, err)
			batches[0] = move
		}
		moves.save(nil, started, false)
		maximum = max(maximum, time.Since(started))
		for _, batch := range batches {
			total += int64(batch.Moved)
		}
		if batches[0].Idle && (!faults || batches[1].Idle) && total < expected {
			t.Fatalf("archive stopped at %d/%d", total, expected)
		}
	}
	moveSeconds := time.Since(moveStart).Seconds()
	stop()
	must(t, <-readDuring)
	n, afterHash := archiveFingerprint(t, ctx, db)
	if n != expected || beforeHash != afterHash || total != expected {
		t.Fatal(n, total, beforeHash, afterHash)
	}
	countSample(0, 100)
	if _, err := q.CaseHistory(ctx, r.JobId+10000, r.ExecutionUnitId, r.AttemptId, -1, 37); err != sql.ErrNoRows {
		t.Fatal("case history accepted a different job", err)
	}
	page := samplePage(int64(*first.NextAfter))
	if len(page.Items) != 37 || !page.Items[0].Archived || page.Items[0].Ordinal != 37 {
		t.Fatal(page)
	}
	if token := os.Getenv("TASKMESH_JOB_READ_TOKEN"); token != "" {
		api := spawn(t, ctx, dir, "archive-read-api", "api")
		api.ready(t, ctx, `"msg":"service_started"`)
		statuses := map[string]int{}
		fetch := func(label string, job int64, credential string, status int) {
			t.Helper()
			url := fmt.Sprintf("http://%s/v1/jobs/%d/units/%d/attempts/%d/cases?after=36&limit=37",
				os.Getenv("TASKMESH_HTTP_ADDR"), job, r.ExecutionUnitId, r.AttemptId)
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			must(t, err)
			req.Header.Set("Authorization", "Bearer "+credential)
			reply, err := http.DefaultClient.Do(req)
			must(t, err)
			defer reply.Body.Close()
			statuses[label] = reply.StatusCode
			if reply.StatusCode != status {
				t.Fatalf("%s: status=%d want=%d", label, reply.StatusCode, status)
			}
			if status == http.StatusOK {
				var items aggregation.CasePage
				must(t, json.NewDecoder(reply.Body).Decode(&items))
				if len(items.Items) != len(page.Items) || items.Items[0] != page.Items[0] {
					t.Fatal(items)
				}
			}
		}
		fetch("invalid_token", r.JobId, "invalid", http.StatusUnauthorized)
		fetch("wrong_job", r.JobId+1, token, http.StatusNotFound)
		fetch("archived_page", r.JobId, token, http.StatusOK)
		evidence(t, dir, "archive-http-authorization", statuses)
	}
	receipt, err := c.ReportExecution(ctx, req)
	must(t, err)
	if !receipt.Replayed {
		t.Fatal(receipt)
	}
	changed := proto.CloneOf(req)
	changed = caseReport(t, changed, make([]string, 100), "")
	if _, err = c.ReportExecution(ctx, changed); err == nil {
		t.Fatal("accepted overwrite of an archived result")
	}
	safety, err := c.ReportStopEvidence(ctx, safetyRequest(t, req.Session, safetyFact(req.Report)))
	must(t, err)
	if !safety.Replayed {
		t.Fatal(safety)
	}
	var charset string
	var connectionLimit int
	var quoted string
	literal := "历史'\\\"; -- \u0000"
	must(t, db.QueryRowContext(ctx, "SELECT @@character_set_connection,@@max_connections,?", literal).Scan(&charset, &connectionLimit, &quoted))
	if charset != "utf8mb4" || quoted != literal {
		t.Fatal(charset, quoted)
	}
	// 独立连接的两种 SQL 模式必须保持参数字节以及 JSON 数字候选语义。
	conn, err := db.Conn(ctx)
	must(t, err)
	defer conn.Close()
	var originalMode string
	must(t, conn.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&originalMode))
	for _, mode := range []string{"STRICT_TRANS_TABLES", "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES"} {
		_, err = conn.ExecContext(ctx, "SET SESSION sql_mode=?", mode)
		must(t, err)
		var sameScope, outsideScope bool
		must(t, conn.QueryRowContext(ctx, `SELECT ?, JSON_CONTAINS(CAST(? AS JSON),CAST(? AS JSON)),
 JSON_CONTAINS(CAST(? AS JSON),CAST(? AS JSON))`, literal, "[2,7]", 7, "[2,7]", 9).
			Scan(&quoted, &sameScope, &outsideScope))
		if quoted != literal || !sameScope || outsideScope {
			t.Fatal(mode, quoted, sameScope, outsideScope)
		}
	}
	_, err = conn.ExecContext(ctx, "SET SESSION sql_mode=?", originalMode)
	must(t, err)
	var readPlan string
	must(t, db.QueryRowContext(ctx, "EXPLAIN FORMAT=JSON SELECT case_ordinal,outcome FROM archived_case_result_history WHERE attempt_id=? AND case_ordinal>? ORDER BY case_ordinal LIMIT ?", r.AttemptId, 0, 38).Scan(&readPlan))
	evidence(t, dir, "archive-capacity", map[string]any{
		"cases_moved": total, "move_seconds": moveSeconds, "total_seconds": time.Since(start).Seconds(), "sha256": afterHash,
		"hot_cold_before": before, "hot_cold_after": archiveTableStats(t, ctx, db),
		"batch_round_max_ms": float64(maximum) / float64(time.Millisecond), "batch_rounds": moves.record(),
		"read_before": readBefore, "read_after": profile(),
		"charset": charset, "max_connections": connectionLimit, "query_explain": json.RawMessage(readPlan),
		"counters_before": counters, "counters_after": mysqlCounters(t, ctx, db), "faults": actions, "t8_and_t10_replayed": true,
	})
}
