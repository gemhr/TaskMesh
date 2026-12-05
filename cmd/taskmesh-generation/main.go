// taskmesh-generation 使用正式应用服务运行单 Worker 生成实验。
package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

func main() {
	n := flag.Int("units", 1000, "执行单元数")
	batch := flag.Int("batch", 500, "每个生成事务的最大单元数")
	key := flag.String("key", "", "唯一轮次键")
	mode := flag.String("mode", "bulk", "bulk、row-text、row-prepared、row-default")
	workers := flag.Int("workers", 0, "正式生成 Worker；0 运行原串行对照")
	queue := flag.Int("queue", 1, "有界队列容量")
	pool := flag.Int("pool", 0, "生成连接上限；0 等于 Worker 数")
	controlPool := flag.Int("control-pool", 1, "控制连接上限")
	full := flag.Bool("full-manifest", false, "流水线保留全量 Manifest 读取，用于对照")
	flag.Parse()
	if err := run(*n, *batch, *key, *mode, *workers, *queue, *pool, *controlPool, *full); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(n, batch int, key, mode string, workers, queue, pool, controlPool int, full bool) error {
	switch mode {
	case "bulk", "row-text", "row-prepared", "row-default":
	default:
		return errors.New("未知的生成模式")
	}
	if n < 1 || batch < 1 || key == "" {
		return errors.New("需要正数 units、batch 及非空 key")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	ctx, closeMetrics := observability.Configure(ctx, slog.Default())
	defer closeMetrics()
	cfg, err := mysql.FromEnv()
	if err != nil {
		return err
	}
	cfg.MaxOpen, cfg.MaxIdle = 1, 1
	if workers < 0 || pool < 0 || (workers > 0 && (mode != "bulk" || controlPool < 1)) {
		return errors.New("无效的并发实验参数")
	}
	if workers > 0 {
		if pool == 0 {
			pool = workers
		}
		cfg.MaxOpen, cfg.MaxIdle = pool, pool
	}
	cfg.InterpolateParams = mode == "bulk" || mode == "row-text"
	db, err := mysql.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	defer observability.From(ctx).TrackPool("generation", db)()
	var version, isolation, charset, sqlMode string
	var flush, syncBin, bin, packet, connectionID int
	if err = db.QueryRowContext(ctx, `SELECT VERSION(),@@session.transaction_isolation,
 @@global.innodb_flush_log_at_trx_commit,@@global.sync_binlog,@@global.log_bin,
 @@session.character_set_client,@@session.sql_mode,@@session.max_allowed_packet,CONNECTION_ID()`).Scan(&version, &isolation, &flush, &syncBin, &bin, &charset, &sqlMode, &packet, &connectionID); err != nil {
		return err
	}
	if flush != 1 || syncBin != 1 || bin != 1 || isolation != "REPEATABLE-READ" {
		return errors.New("MySQL 持久化或隔离配置不符合实验口径")
	}
	if cfg.InterpolateParams && charset != "utf8mb4" {
		return fmt.Errorf("unexpected client charset: %s", charset)
	}
	started := time.Now()
	plan := generation.Plan{Items: make([]string, n), ExecutorID: "wp1-virtual"}
	for i := range plan.Items {
		plan.Items[i] = fmt.Sprintf("mock:v1:%09d", i)
	}
	input := time.Since(started)
	fixture, _ := json.Marshal(plan)
	fingerprint := sha256.Sum256(fixture)
	// 预置已注册的虚拟节点。该实验在独立 Compose 数据库运行。
	if _, err = db.ExecContext(ctx, `INSERT INTO executor_nodes (id,session_epoch,lease_until,capabilities)
 VALUES (?,1,TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(6)),'INDEPENDENT')
 ON DUPLICATE KEY UPDATE lease_until=TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(6))`, plan.ExecutorID); err != nil {
		return err
	}
	control := db
	if workers > 0 {
		controlCfg := cfg
		controlCfg.MaxOpen, controlCfg.MaxIdle = controlPool, controlPool
		control, err = mysql.Open(ctx, controlCfg)
		if err != nil {
			return err
		}
		defer control.Close()
		defer observability.From(ctx).TrackPool("generation_control", control)()
	}
	beforePool, beforeControl := db.Stats(), control.Stats()
	var memoryBefore, memoryAfter runtime.MemStats
	runtime.ReadMemStats(&memoryBefore)
	before, err := counters(ctx, db, workers > 0)
	if err != nil {
		return err
	}
	service := generation.New(db)
	if mode != "bulk" {
		service = generation.NewProtocolExperiment(db, mode == "row-prepared")
	}
	started = time.Now()
	job, err := service.Accept(ctx, "wp1-baseline", key, plan)
	if err != nil {
		return err
	}
	if err = service.Initialize(ctx, job, plan, batch); err != nil {
		return err
	}
	initTime := time.Since(started)
	var claimTime, t3, snapshotRead, snapshotDecode time.Duration
	var snapshotBytes, chunkCount int
	var batchMillis []float64
	generationStart := time.Now()
	var parallel generation.PipelineStats
	var completion, generationTime time.Duration
	var progress generation.Progress
	if workers > 0 {
		parallel, err = service.GenerateJob(ctx, control, job, generation.PipelineOptions{
			Workers: workers, QueueCapacity: queue, Lease: 30 * time.Second, ReadFullManifest: full})
		if err != nil {
			return err
		}
		progress = generation.Complete
		completion, generationTime = parallel.Completion, parallel.Generation
		claimTime, snapshotRead, snapshotDecode = parallel.Claim, parallel.SnapshotRead, parallel.SnapshotDecode
		snapshotBytes, chunkCount, batchMillis = parallel.SnapshotBytes, parallel.Chunks, parallel.T3Millis
		for _, ms := range batchMillis {
			t3 += time.Duration(ms * float64(time.Millisecond))
		}
	} else {
		for i := 0; i < 1+(n-1)/batch; i++ {
			now := time.Now()
			claim, err := service.Claim(ctx, job, "serial", 30*time.Second)
			claimTime += time.Since(now)
			if err != nil {
				return err
			}
			now = time.Now()
			measurement, err := service.MeasureGenerate(ctx, claim)
			elapsed := time.Since(now)
			t3 += elapsed
			batchMillis = append(batchMillis, float64(elapsed)/float64(time.Millisecond))
			snapshotRead += measurement.Read
			snapshotDecode += measurement.Decode
			snapshotBytes += measurement.SnapshotBytes
			chunkCount += measurement.Chunks
			if err != nil {
				return err
			}
		}
		generationTime = time.Since(generationStart)
		now := time.Now()
		progress, err = service.CheckComplete(ctx, job)
		completion = time.Since(now)
	}
	total := time.Since(started)
	runtime.ReadMemStats(&memoryAfter)
	afterPool, afterControl := db.Stats(), control.Stats()
	if err != nil {
		return err
	}
	if progress != generation.Complete {
		return fmt.Errorf("生成未完成: %s", progress)
	}
	after, err := counters(ctx, db, workers > 0)
	if err != nil {
		return err
	}
	for name, v := range after {
		after[name] = v - before[name]
	}
	scope := "session"
	if workers == 0 {
		var finalConnectionID int
		if err = db.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&finalConnectionID); err != nil {
			return err
		}
		if finalConnectionID != connectionID {
			return errors.New("实验期间 MySQL 会话发生变化")
		}
	} else {
		scope = "isolated_mysql_global"
	}
	// SHOW SESSION STATUS 本身在采样边界之外，不计入 SQL 总数。
	sqlCount := after["Com_insert"] + after["Com_update"] + after["Com_update_multi"] + after["Com_select"]
	verified, err := audit(ctx, db, job, key, plan, batch)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"mode": mode, "charset": charset, "sql_mode": sqlMode, "max_allowed_packet": packet, "workers": max(1, workers),
		"queue_capacity": queue, "full_manifest": full, "peak_queue": parallel.PeakQueue, "backpressure": parallel.Backpressure,
		"peak_t3": parallel.PeakT3, "peak_pool_in_use_sample": parallel.PeakInUse, "retries": parallel.Retries,
		"counter_scope": scope, "pool_before": beforePool, "pool_after": afterPool, "control_before": beforeControl, "control_after": afterControl,
		"pool_wait_count_delta":   afterPool.WaitCount - beforePool.WaitCount,
		"pool_wait_seconds_delta": (afterPool.WaitDuration - beforePool.WaitDuration).Seconds(),
		"pool_lifetime_seconds":   cfg.Lifetime.Seconds(), "pool_idle_timeout_seconds": 0,
		"alloc_bytes_delta": memoryAfter.TotalAlloc - memoryBefore.TotalAlloc, "gc_delta": memoryAfter.NumGC - memoryBefore.NumGC,
		"fixture_bytes": len(fixture), "fixture_sha256": hex.EncodeToString(fingerprint[:]),
		"snapshot_bytes_read": snapshotBytes, "snapshot_reads": len(batchMillis), "snapshot_read_seconds": snapshotRead.Seconds(), "snapshot_decode_seconds": snapshotDecode.Seconds(),
		"t3_batch_ms": batchMillis, "sql_chunk_limit": generation.SQLChunk, "chunk_count": chunkCount,
		"application_text_queries": sqlCount - after["Com_stmt_execute"],
		"job_id":                   job, "key": key, "units": n, "batch_size": batch, "mysql_version": version, "isolation": isolation,
		"flush_at_commit": flush, "log_bin": bin, "sync_binlog": syncBin, "max_open": cfg.MaxOpen, "max_idle": cfg.MaxIdle,
		"input_seconds": input.Seconds(), "initialization_seconds": initTime.Seconds(), "claim_seconds": claimTime.Seconds(),
		"t3_seconds": t3.Seconds(), "completion_seconds": completion.Seconds(), "total_seconds": total.Seconds(),
		"generation_seconds": generationTime.Seconds(), "total_per_second": float64(n) / total.Seconds(),
		"generation_per_second": float64(n) / generationTime.Seconds(), "t3_only_per_second": float64(n) / t3.Seconds(),
		"session_status_delta": after, "application_sql": sqlCount, "explicit_commits": after["Com_commit"],
		"explicit_rollbacks": after["Com_rollback"], "t1_autocommit": 1, "verified": verified,
	})
}

func counters(ctx context.Context, db *sql.DB, global bool) (map[string]int64, error) {
	scope := "SESSION"
	if global {
		scope = "GLOBAL"
	}
	rows, err := db.QueryContext(ctx, "SHOW "+scope+` STATUS WHERE Variable_name IN
 ('Com_insert','Com_update','Com_update_multi','Com_select','Com_commit','Com_rollback','Com_stmt_prepare','Com_stmt_execute','Com_stmt_close','Com_begin')`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var name string
		var value int64
		if err = rows.Scan(&name, &value); err != nil {
			return nil, err
		}
		out[name] = value
	}
	return out, rows.Err()
}

func audit(ctx context.Context, db *sql.DB, job int64, key string, plan generation.Plan, batch int) (map[string]int, error) {
	var status, scope, storedKey, requestDigest, digest string
	var generated bool
	var body []byte
	var count, size int
	err := db.QueryRowContext(ctx, `SELECT j.status,j.caller_scope,j.request_key,j.request_digest,j.generated_at IS NOT NULL,
 m.snapshot,m.digest,m.item_count,m.batch_size FROM jobs j JOIN manifests m ON m.job_id=j.id WHERE j.id=?`, job).
		Scan(&status, &scope, &storedKey, &requestDigest, &generated, &body, &digest, &count, &size)
	if err != nil {
		return nil, err
	}
	var saved generation.Plan
	if err = json.Unmarshal(body, &saved); err != nil {
		return nil, err
	}
	expected, _ := json.Marshal(plan)
	observed, _ := json.Marshal(saved)
	hash := sha256.Sum256(expected)
	if string(observed) != string(expected) || scope != "wp1-baseline" || storedKey != key || requestDigest != digest ||
		digest != hex.EncodeToString(hash[:]) || status != "GENERATING" || !generated || count != len(plan.Items) || size != batch {
		return nil, errors.New("Job 或 Manifest 对账失败")
	}
	batches, err := db.QueryContext(ctx, `SELECT batch_no,range_start,range_end,status FROM job_batches WHERE job_id=? ORDER BY batch_no`, job)
	if err != nil {
		return nil, err
	}
	defer batches.Close()
	no := 0
	for batches.Next() {
		var index, start, end int
		if err = batches.Scan(&index, &start, &end, &status); err != nil {
			return nil, err
		}
		if index != no || start != no*batch || end != min(start+batch, count) || start >= end || status != "DONE" {
			return nil, errors.New("批次范围对账失败")
		}
		no++
	}
	if err = batches.Err(); err != nil {
		return nil, err
	}
	if no != 1+(count-1)/batch {
		return nil, errors.New("批次数量不匹配")
	}
	rows, err := db.QueryContext(ctx, `SELECT u.plan_key,u.batch_no,u.id,u.kind,u.status,u.current_attempt_id,
 a.id,a.attempt_no,a.executor_id,a.executor_session_epoch,a.status,o.message_id,o.command_kind,o.status,o.envelope
 FROM execution_units u LEFT JOIN execution_attempts a ON a.execution_unit_id=u.id
 LEFT JOIN outbox_events o ON o.attempt_id=a.id WHERE u.job_id=? ORDER BY u.plan_key`, job)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	index := 0
	for rows.Next() {
		var planKey, batchNo, attemptNo int
		var unit, attempt, current, epoch int64
		var kind, unitState, node, attemptState, messageID, command, state string
		var envelope []byte
		if err = rows.Scan(&planKey, &batchNo, &unit, &kind, &unitState, &current, &attempt, &attemptNo, &node, &epoch, &attemptState, &messageID, &command, &state, &envelope); err != nil {
			return nil, err
		}
		var env generation.Envelope
		if err = json.Unmarshal(envelope, &env); err != nil {
			return nil, err
		}
		want := generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: fmt.Sprintf("execute-%d", attempt),
			UnitID: unit, AttemptID: attempt, ExecutorID: plan.ExecutorID, Epoch: 1, ManifestID: job, Digest: digest, PlanKey: index}
		if index >= count || planKey != index || batchNo != index/batch || current != attempt || attemptNo != 1 || epoch != 1 || node != plan.ExecutorID ||
			kind != "INDEPENDENT" || unitState != "DISPATCHED" || attemptState != "ASSIGNED" || state != "PENDING" || command != "EXECUTE" || messageID != want.MessageID || env != want {
			return nil, fmt.Errorf("执行单元 %d 对账失败", index)
		}
		index++
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if index != count {
		return nil, fmt.Errorf("执行单元范围缺口: %d/%d", index, count)
	}
	return map[string]int{"jobs": 1, "manifests": 1, "job_batches": no, "execution_units": index, "execution_attempts": index, "outbox_events": index}, nil
}
