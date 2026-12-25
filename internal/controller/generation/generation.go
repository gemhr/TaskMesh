// Package generation 实现独立任务的正式受理、规划及串行生成事务。
package generation

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"time"

	driver "github.com/go-sql-driver/mysql"

	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

var (
	ErrConflict      = errors.New("请求幂等键对应的内容不同")
	ErrNoBatch       = errors.New("没有可认领的批次")
	ErrClaim         = errors.New("批次认领已失效")
	ErrStopped       = errors.New("Job 已停止")
	errPermanentPlan = errors.New("不可变执行计划损坏")
	ErrBinding       = errors.New("Executor 会话未满足独立任务派发条件")
	ErrCommitUnknown = errors.New("提交结果未知，请以原业务标识重新查询或调用")
	// 与 broker.Declare 的稳定定向队列 ID 约束一致。
	executorIDPattern = regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,62}$")
)

type Plan struct {
	Items        []string          `json:"items"`
	ExecutorID   string            `json:"executor_id"`
	Environments []EnvironmentPlan `json:"environments,omitempty"`
}

type Service struct {
	db              *sql.DB
	experiment      string
	projectManifest bool
}

// NewProtocolExperiment 保留逐行 SQL，用于隔离客户端协议的影响。
func NewProtocolExperiment(db *sql.DB, prepared bool) *Service {
	mode := "row"
	if prepared {
		mode = "tx-prepared"
	}
	return &Service{db: db, experiment: mode}
}

func New(db *sql.DB) *Service { return &Service{db: db} }

func snapshot(plan Plan) ([]byte, string, error) {
	if len(plan.Environments) > 0 {
		return environmentSnapshot(plan)
	}
	if len(plan.Items) == 0 || len(plan.Items) > 2147483647 || !executorIDPattern.MatchString(plan.ExecutorID) {
		return nil, "", errors.New("无效的独立任务计划")
	}
	for _, item := range plan.Items {
		if item == "" {
			return nil, "", errors.New("执行计划包含空引用")
		}
	}
	body, err := json.Marshal(plan)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(body)
	return body, hex.EncodeToString(sum[:]), nil
}

func PlanDigest(plan Plan) (string, error) {
	_, digest, err := snapshot(plan)
	return digest, err
}

func Validate(plan Plan) error {
	_, _, err := snapshot(plan)
	return err
}

// Accept 执行 T1。幂等键仅在认证调用方（由入口提供）的范围内有效。
func (s *Service) Accept(ctx context.Context, scope, key string, plan Plan) (id int64, outcomeErr error) {
	outcome := "error"
	observe := observability.From(ctx).Start("job_accept")
	defer func() {
		if outcomeErr != nil {
			outcome = "error"
		}
		observe(outcome)
	}()
	if len(scope) == 0 || len(scope) > 128 || len(key) == 0 || len(key) > 128 {
		return 0, errors.New("无效的请求作用域或幂等键")
	}
	_, digest, err := snapshot(plan)
	if err != nil {
		return 0, err
	}
	result, err := s.db.ExecContext(ctx, "INSERT INTO jobs (caller_scope,request_key,request_digest) VALUES (?,?,?)", scope, key, digest)
	if err == nil {
		outcome = "created"
		return result.LastInsertId()
	}
	var mysqlErr *driver.MySQLError
	if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1062 {
		if mysqlErr != nil {
			return 0, err
		}
		return 0, errors.Join(ErrCommitUnknown, err)
	}
	var existing string
	if err := s.db.QueryRowContext(ctx, "SELECT id,request_digest FROM jobs WHERE caller_scope=? AND request_key=?", scope, key).Scan(&id, &existing); err != nil {
		return 0, err
	}
	if existing != digest {
		return 0, ErrConflict
	}
	outcome = "replayed"
	return id, nil
}

// Initialize 以 T2 原子发布不可变快照和半开批次范围。重入沿用首次成功的批大小。
func (s *Service) Initialize(ctx context.Context, jobID int64, plan Plan, batchSize int) error {
	if batchSize < 1 || batchSize > 2147483647 {
		return errors.New("无效的批大小")
	}
	body, digest, err := snapshot(plan)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var requestDigest, status string
	var stop sql.NullString
	if err = tx.QueryRowContext(ctx, "SELECT request_digest,status,stop_reason FROM jobs WHERE id=? FOR UPDATE", jobID).Scan(&requestDigest, &status, &stop); err != nil {
		return err
	}
	if requestDigest != digest {
		return ErrConflict
	}
	if stop.Valid {
		return ErrStopped
	}
	var manifestDigest string
	err = tx.QueryRowContext(ctx, "SELECT digest FROM manifests WHERE job_id=?", jobID).Scan(&manifestDigest)
	if err == nil {
		if manifestDigest != digest {
			return ErrConflict
		}
		return commit(tx)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if status != "ACCEPTED" {
		return ErrStopped
	}
	count := len(plan.Items)
	if len(plan.Environments) > 0 {
		versions := len(plan.Environments[0].Versions)
		count = len(plan.Environments) * versions
		batchSize = max(1, batchSize/versions) * versions
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO manifests (job_id,digest,snapshot,item_count,batch_size) VALUES (?,?,?,?,?)", jobID, digest, string(body), count, batchSize); err != nil {
		return err
	}
	for start, no := 0, 0; start < count; no++ {
		end := start + min(batchSize, count-start)
		if _, err = tx.ExecContext(ctx, "INSERT INTO job_batches (job_id,batch_no,range_start,range_end) VALUES (?,?,?,?)", jobID, no, start, end); err != nil {
			return err
		}
		start = end
	}
	if len(plan.Environments) > 0 {
		if err = initializeEnvironments(ctx, tx, jobID, string(body), batchSize, len(plan.Environments[0].Versions)); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, "UPDATE jobs SET status='GENERATING' WHERE id=?", jobID); err != nil {
		return err
	}
	return commit(tx)
}

type Claim struct {
	JobID      int64
	BatchNo    int32
	Owner      string
	Generation int64
}

func (s *Service) Claim(ctx context.Context, jobID int64, owner string, lease time.Duration) (Claim, error) {
	return s.claim(ctx, jobID, owner, lease, nil)
}

func (s *Service) claim(ctx context.Context, jobID int64, owner string, lease time.Duration, batch *int32) (Claim, error) {
	claim := Claim{JobID: jobID, Owner: owner}
	if len(owner) == 0 || len(owner) > 128 || lease.Microseconds() < 1 {
		return claim, errors.New("无效的认领参数")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return claim, err
	}
	defer tx.Rollback()
	if err = checkGenerating(ctx, tx, jobID); err != nil {
		return claim, err
	}
	if batch == nil {
		err = tx.QueryRowContext(ctx, `SELECT batch_no,claim_generation FROM job_batches
 WHERE job_id=? AND (status='PENDING' OR (status='CLAIMED' AND lease_until<=UTC_TIMESTAMP(6)))
 ORDER BY batch_no LIMIT 1 FOR UPDATE SKIP LOCKED`, jobID).Scan(&claim.BatchNo, &claim.Generation)
	} else {
		err = tx.QueryRowContext(ctx, `SELECT batch_no,claim_generation FROM job_batches FORCE INDEX (PRIMARY)
   WHERE job_id=? AND batch_no=? AND (status='PENDING' OR (status='CLAIMED' AND lease_until<=UTC_TIMESTAMP(6)))
   FOR UPDATE SKIP LOCKED`, jobID, *batch).Scan(&claim.BatchNo, &claim.Generation)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return claim, ErrNoBatch
	}
	if err != nil {
		return claim, err
	}
	claim.Generation++
	_, err = tx.ExecContext(ctx, `UPDATE job_batches SET status='CLAIMED',owner=?,claim_generation=?,
 lease_until=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)) WHERE job_id=? AND batch_no=?`,
		owner, claim.Generation, lease.Microseconds(), jobID, claim.BatchNo)
	if err != nil {
		return claim, err
	}
	return claim, commit(tx)
}

func checkGenerating(ctx context.Context, tx *sql.Tx, jobID int64) error {
	var status string
	var stop sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT status,stop_reason FROM jobs WHERE id=? FOR SHARE", jobID).Scan(&status, &stop); err != nil {
		return err
	}
	if stop.Valid || (status != "GENERATING" && status != "ACTIVE") {
		return ErrStopped
	}
	return nil
}

type Envelope struct {
	Version       int    `json:"protocol_version"`
	Kind          string `json:"command_kind"`
	MessageID     string `json:"message_id"`
	UnitID        int64  `json:"execution_unit_id"`
	AttemptID     int64  `json:"attempt_id"`
	ExecutorID    string `json:"executor_id"`
	Epoch         int64  `json:"executor_session_epoch"`
	ManifestID    int64  `json:"manifest_id"`
	Digest        string `json:"manifest_digest"`
	PlanKey       int    `json:"plan_key"`
	ResourceID    int64  `json:"resource_id,omitempty"`
	ResourceToken int64  `json:"resource_fencing_token,omitempty"`
	CaseCount     int    `json:"case_count,omitempty"`
}

// Generate 写入业务事实和 DONE。已提交结果以 DONE 为准，重复调用安全。
func (s *Service) Generate(ctx context.Context, claim Claim) error {
	return s.generate(ctx, claim, nil, nil)
}

// BatchMeasurement 记录基准用的快照读取和解析开销。
type BatchMeasurement struct {
	SnapshotBytes int
	Read, Decode  time.Duration
	Chunks        int
	enter         func() func()
}

func (s *Service) MeasureGenerate(ctx context.Context, claim Claim) (BatchMeasurement, error) {
	var measurement BatchMeasurement
	err := s.generate(ctx, claim, nil, &measurement)
	return measurement, err
}

func (s *Service) generate(ctx context.Context, claim Claim, beforeCommit func() error, measurement *BatchMeasurement) (outcomeErr error) {
	metric := observability.From(ctx)
	observe := metric.Start("generation_batch")
	var generated int
	defer func() {
		if outcomeErr != nil {
			observe("error")
			return
		}
		if generated > 0 {
			metric.Event("generation_units", "committed", generated)
			observe("committed")
		} else {
			observe("noop")
		}
	}()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	jobErr := checkGenerating(ctx, tx, claim.JobID)
	if jobErr != nil && !errors.Is(jobErr, ErrStopped) {
		return jobErr
	}
	var status string
	var start, end int
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT status,range_start,range_end,
 COALESCE(status='CLAIMED' AND BINARY owner=? AND claim_generation=? AND lease_until>UTC_TIMESTAMP(6),0)
 FROM job_batches WHERE job_id=? AND batch_no=? FOR UPDATE`, claim.Owner, claim.Generation, claim.JobID, claim.BatchNo).
		Scan(&status, &start, &end, &valid)
	if err != nil {
		return err
	}
	if status == "DONE" {
		return commit(tx)
	}
	if jobErr != nil {
		return jobErr
	}
	if !valid {
		return ErrClaim
	}
	var digest, node string
	var items int
	snapshotStart := time.Now()
	if s.projectManifest {
		// 生成只使用节点和范围。完整不可变快照仍供执行和对账。
		err = tx.QueryRowContext(ctx, `SELECT JSON_UNQUOTE(JSON_EXTRACT(snapshot,'$.executor_id')),item_count,digest
   FROM manifests WHERE job_id=?`, claim.JobID).Scan(&node, &items, &digest)
		if err != nil {
			return err
		}
		if measurement != nil {
			measurement.Read = time.Since(snapshotStart)
		}
	} else {
		var body []byte
		if err = tx.QueryRowContext(ctx, "SELECT snapshot,digest FROM manifests WHERE job_id=?", claim.JobID).Scan(&body, &digest); err != nil {
			return err
		}
		decodeStart := time.Now()
		var plan Plan
		if err = json.Unmarshal(body, &plan); err != nil {
			return errors.Join(errPermanentPlan, err)
		}
		node, items = plan.ExecutorID, len(plan.Items)
		if len(plan.Environments) > 0 {
			items = len(plan.Environments) * len(plan.Environments[0].Versions)
		}
		if measurement != nil {
			measurement.SnapshotBytes = len(body)
			measurement.Read = decodeStart.Sub(snapshotStart)
			measurement.Decode = time.Since(decodeStart)
		}
	}
	if start < 0 || start >= end || end > items {
		return errors.Join(errPermanentPlan, errors.New("批次超出快照范围"))
	}
	if node == "" {
		err = generateVersions(ctx, tx, claim, start, end, beforeCommit)
		if err == nil {
			generated = end - start
		}
		return err
	}
	var epoch int64
	err = tx.QueryRowContext(ctx, `SELECT session_epoch FROM executor_nodes WHERE id=? AND capabilities='INDEPENDENT'
 AND session_epoch>0 AND lease_until>UTC_TIMESTAMP(6) FOR SHARE`, node).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBinding
	}
	if err != nil {
		return err
	}
	if measurement != nil && measurement.enter != nil {
		defer measurement.enter()()
	}
	if s.experiment != "" {
		err = writeRows(ctx, tx, claim, start, end, node, epoch, digest, s.experiment == "tx-prepared")
	} else {
		err = writeChunks(ctx, tx, claim, start, end, node, epoch, digest, measurement)
	}
	if err != nil {
		return err
	}
	// 在业务写入后再次检查数据库时间及原认领，过期则整笔回滚。
	result, err := tx.ExecContext(ctx, `UPDATE job_batches SET status='DONE' WHERE job_id=? AND batch_no=?
 AND status='CLAIMED' AND BINARY owner=? AND claim_generation=? AND lease_until>UTC_TIMESTAMP(6)
 AND EXISTS (SELECT 1 FROM executor_nodes WHERE id=? AND session_epoch=? AND lease_until>UTC_TIMESTAMP(6))`,
		claim.JobID, claim.BatchNo, claim.Owner, claim.Generation, node, epoch)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 1 {
		return ErrClaim
	}
	if beforeCommit != nil {
		if err = beforeCommit(); err != nil {
			return err
		}
	}
	err = commit(tx)
	if err == nil {
		generated = end - start
	}
	return err
}

type Progress string

const (
	Pending  Progress = "PENDING"
	Complete Progress = "COMPLETE"
	Failed   Progress = "FAILED"
)

// CheckComplete 持 Job 排他锁与生成和停止事实串行，只记录生成完成事实。
func (s *Service) CheckComplete(ctx context.Context, jobID int64) (Progress, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var status string
	var stop sql.NullString
	var generated bool
	if err = tx.QueryRowContext(ctx, "SELECT status,stop_reason,generated_at IS NOT NULL FROM jobs WHERE id=? FOR UPDATE", jobID).Scan(&status, &stop, &generated); err != nil {
		return "", err
	}
	var total, done, failed int
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*),COUNT(CASE WHEN status='DONE' THEN 1 END),COUNT(CASE WHEN status='FAILED' THEN 1 END) FROM job_batches WHERE job_id=?", jobID).Scan(&total, &done, &failed); err != nil {
		return "", err
	}
	if generated {
		return Complete, commit(tx)
	}
	if failed > 0 || slices.Contains([]string{"FAILED", "FAILING"}, status) {
		return Failed, commit(tx)
	}
	if stop.Valid || total == 0 || done != total {
		return Pending, commit(tx)
	}
	var count, batchSize int
	if err = tx.QueryRowContext(ctx, "SELECT item_count,batch_size FROM manifests WHERE job_id=?", jobID).Scan(&count, &batchSize); err != nil {
		return "", err
	}
	if total != 1+(count-1)/batchSize {
		return Pending, commit(tx)
	}
	if _, err = tx.ExecContext(ctx, "UPDATE jobs SET generated_at=UTC_TIMESTAMP(6) WHERE id=?", jobID); err != nil {
		return "", err
	}
	return Complete, commit(tx)
}

func commit(tx *sql.Tx) error {
	if err := tx.Commit(); err != nil {
		return errors.Join(ErrCommitUnknown, err)
	}
	return nil
}
