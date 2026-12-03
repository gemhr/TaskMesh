package generation

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPermanentInvalidRangeUsesT11(t *testing.T) {
	ctx, s := integration(t)
	job, _, _ := fixture(t, ctx, s, 2, 1)
	// 构造不可修复的历史计划损坏。失效 Lease 或暂时性数据库错误走原重试。
	_, err := s.db.ExecContext(ctx, "UPDATE job_batches SET range_end=3 WHERE job_id=? AND batch_no=0", job)
	must(t, err)
	_, err = s.GenerateJob(ctx, nil, job, PipelineOptions{Workers: 1, QueueCapacity: 1, Lease: time.Minute})
	if !errors.Is(err, errPermanentPlan) {
		t.Fatal(err)
	}
	var state, batch, source, key string
	var units int
	must(t, s.db.QueryRowContext(ctx, `SELECT j.status,b.status,s.source,s.request_id,
 (SELECT COUNT(*) FROM execution_units WHERE job_id=j.id) FROM jobs j
 JOIN job_batches b ON b.job_id=j.id JOIN job_stops s ON s.job_id=j.id WHERE j.id=? AND b.batch_no=0`, job).
		Scan(&state, &batch, &source, &key, &units))
	if state != "FAILING" || batch != "FAILED" || source != "PLANNER" || key != "batch-0" || units != 0 {
		t.Fatal(state, batch, source, key, units)
	}
	t.Logf("Planner 提交 Job=%s Batch=%s Source=%s Key=%s Units=%d", state, batch, source, key, units)
	if dir := os.Getenv("TASKMESH_SESSION_EVIDENCE"); dir != "" {
		must(t, os.WriteFile(filepath.Join(dir, "generation-permanent-state.txt"), []byte(state+" "+batch+" "+source+" "+key+"\n"), 0600))
	}
}
