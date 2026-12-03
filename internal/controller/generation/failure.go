package generation

import (
	"context"

	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
)

// FailPermanently 提交 Planner 已裁决的永久失败。批次失败必须持有当前认领，T2 前传 nil。
func (s *Service) FailPermanently(ctx context.Context, job int64, key, reason string, claim *Claim) (jobstop.Fact, error) {
	var batch *jobstop.BatchClaim
	if claim != nil {
		if claim.JobID != job {
			return jobstop.Fact{}, ErrClaim
		}
		batch = &jobstop.BatchClaim{Number: int(claim.BatchNo), Owner: claim.Owner, Generation: claim.Generation}
	}
	return jobstop.New(s.db).FailGeneration(ctx, job, key, reason, batch)
}
