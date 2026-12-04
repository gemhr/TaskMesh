package generation

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
)

type EnvironmentPlan struct {
	ResourceType      string   `json:"resource_type"`
	Capability        string   `json:"capability"`
	Source            string   `json:"source"`
	Versions          []string `json:"versions"`
	Cases             []string `json:"cases,omitempty"`
	StopOnCaseFailure bool     `json:"stop_on_case_failure,omitempty"`
}

var resourceLabel = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,63}$")

func environmentSnapshot(plan Plan) ([]byte, string, error) {
	versions := len(plan.Environments[0].Versions)
	if len(plan.Items) != 0 || plan.ExecutorID != "" || versions < 1 || versions > 3 || len(plan.Environments) > 2147483647/versions {
		return nil, "", errors.New("无效的环境版本计划")
	}
	for _, env := range plan.Environments {
		if !resourceLabel.MatchString(env.ResourceType) || !resourceLabel.MatchString(env.Capability) ||
			(env.Source != "CI" && env.Source != "MANUAL") || len(env.Versions) != versions {
			return nil, "", errors.New("资源类型、来源或版本数无效")
		}
		if len(env.Cases) > 100 {
			return nil, "", errors.New("每版本最多 100 项 Case")
		}
		for _, name := range env.Cases {
			if name == "" {
				return nil, "", errors.New("Case 引用为空")
			}
		}
		for _, version := range env.Versions {
			if version == "" {
				return nil, "", errors.New("版本引用为空")
			}
		}
	}
	body, err := json.Marshal(plan)
	sum := sha256.Sum256(body)
	return body, hex.EncodeToString(sum[:]), err
}

func initializeEnvironments(ctx context.Context, tx *sql.Tx, job int64, snapshot string, batchSize, versions int) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO environment_runs
 (job_id,batch_no,environment_plan_key,first_plan_key,version_count,resource_type,capability,source)
 SELECT ?, ((x.ord-1)*?) DIV ?, x.ord-1,(x.ord-1)*?, ?,x.resource_type,x.capability,x.source
 FROM JSON_TABLE(?, '$.environments[*]' COLUMNS(ord FOR ORDINALITY,
 resource_type VARCHAR(64) PATH '$.resource_type', capability VARCHAR(64) PATH '$.capability',
 source VARCHAR(16) PATH '$.source')) x`, job, versions, batchSize, versions, versions, snapshot)
	return err
}

func generateVersions(ctx context.Context, tx *sql.Tx, claim Claim, start, end int, beforeCommit func() error) error {
	res, err := tx.ExecContext(ctx, `INSERT INTO execution_units (job_id,batch_no,plan_key,kind,environment_run_id,version_ordinal)
 SELECT e.job_id,e.batch_no,e.first_plan_key+v.ordinal,'VERSION',e.id,v.ordinal
 FROM environment_runs e JOIN (SELECT 0 AS ordinal UNION ALL SELECT 1 UNION ALL SELECT 2) v ON v.ordinal<e.version_count
 WHERE e.job_id=? AND e.batch_no=?`, claim.JobID, claim.BatchNo)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != int64(end-start) {
		return errors.Join(errPermanentPlan, errors.New("环境批次与版本范围不符"))
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO case_executions(execution_unit_id,case_ordinal)
 SELECT u.id,c.ordinal-1 FROM execution_units u JOIN environment_runs e ON e.id=u.environment_run_id
 JOIN manifests m ON m.job_id=u.job_id JOIN JSON_TABLE(COALESCE(JSON_EXTRACT(m.snapshot,CONCAT('$.environments[',e.environment_plan_key,'].cases')),JSON_ARRAY()),
 '$[*]' COLUMNS(ordinal FOR ORDINALITY)) c WHERE u.job_id=? AND u.batch_no=?`, claim.JobID, claim.BatchNo)
	if err != nil {
		return err
	}
	res, err = tx.ExecContext(ctx, `UPDATE job_batches SET status='DONE'
 WHERE job_id=? AND batch_no=? AND status='CLAIMED' AND BINARY owner=? AND claim_generation=?
 AND lease_until>UTC_TIMESTAMP(6)`, claim.JobID, claim.BatchNo, claim.Owner, claim.Generation)
	if err != nil {
		return err
	}
	n, err = res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrClaim
	}
	if beforeCommit != nil {
		if err = beforeCommit(); err != nil {
			return err
		}
	}
	return commit(tx)
}
