package aggregation

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"regexp"
	"strings"
)

type SignalCase struct {
	Unit, Attempt, Environment, Resource                                    int64
	Ordinal                                                                 int
	Case, Feature, Version, Build, Outcome, Error, Symptom, Report, Cluster string
	ProducedUS, ReceivedUS                                                  int64
	Settled                                                                 bool
}
type SignalCluster struct {
	Revision               string
	Failures, Environments int
}
type SignalPage struct {
	Job                    int64
	Status, Rule, Revision string
	Planned, Unknown, Next int
	Items                  []SignalCase
	Clusters               map[string]SignalCluster
}

var signalPath = regexp.MustCompile(`^(rx|tx)/(offset|gain)/[0-9]{1,2}$`)
var signalVersion = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}@[a-f0-9]{64}$`)

func hashFact(v any) string {
	raw, _ := json.Marshal(v)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

// SignalCases 使用同一快照内的有效 Attempt 和冷热历史。仅支持小批次，不截断聚类分母。
func (q *Query) SignalCases(ctx context.Context, job int64, offset int, deployment string) (SignalPage, error) {
	p := SignalPage{Job: job, Rule: "signal.v1", Clusters: map[string]SignalCluster{}}
	if job <= 0 || offset < 0 || deployment == "" {
		return p, ErrPage
	}
	rows, err := q.db.QueryContext(ctx, `SELECT j.status,u.id,COALESCE(a.id,0),e.id,COALESCE(a.resource_id,0),c.case_ordinal,
 JSON_UNQUOTE(JSON_EXTRACT(m.snapshot,CONCAT('$.environments[',e.environment_plan_key,'].cases[',c.case_ordinal,']'))),
 JSON_UNQUOTE(JSON_EXTRACT(m.snapshot,CONCAT('$.environments[',e.environment_plan_key,'].versions[',u.version_ordinal,']'))),
 JSON_EXTRACT(m.snapshot,CONCAT('$.environments[',e.environment_plan_key,'].cases')),
 COALESCE(h.outcome,k.outcome,c.state),COALESCE(HEX(r.digest),''),COALESCE(r.result_body,''),
 COALESCE(TIMESTAMPDIFF(MICROSECOND,'1970-01-01',r.accepted_at),0),s.attempt_id IS NOT NULL
 FROM jobs j JOIN manifests m ON m.job_id=j.id JOIN execution_units u ON u.job_id=j.id
 JOIN environment_runs e ON e.id=u.environment_run_id JOIN case_executions c ON c.execution_unit_id=u.id
 LEFT JOIN execution_attempts a ON a.id=u.current_attempt_id
 LEFT JOIN execution_reports r ON r.attempt_id=a.id AND r.report_seq=1
 LEFT JOIN resource_safety_settlements s ON s.attempt_id=a.id
 LEFT JOIN case_result_history h ON h.attempt_id=a.id AND h.case_ordinal=c.case_ordinal
 LEFT JOIN archived_case_result_history k ON k.attempt_id=a.id AND k.case_ordinal=c.case_ordinal
 WHERE j.id=? AND e.capability='ci-signal' ORDER BY u.plan_key,c.case_ordinal LIMIT 601`, job)
	if err != nil {
		return p, err
	}
	defer rows.Close()
	var all []SignalCase
	members := map[string][]SignalCase{}
	for rows.Next() {
		var x SignalCase
		var raw, planned []byte
		if err = rows.Scan(&p.Status, &x.Unit, &x.Attempt, &x.Environment, &x.Resource, &x.Ordinal, &x.Case, &x.Version, &planned, &x.Outcome, &x.Report, &raw, &x.ReceivedUS, &x.Settled); err != nil {
			return p, err
		}
		if len(all) >= 600 || !signalPath.MatchString(x.Case) || !signalVersion.MatchString(x.Version) {
			return p, ErrPage
		}
		x.Feature = strings.Split(x.Case, "/")[0]
		var report result.ExecutionResult
		if len(raw) > 0 && json.Unmarshal(raw, &report) != nil {
			return p, ErrPage
		}
		x.ProducedUS = report.EndedUS
		ev := report.Signal
		var cases []string
		if json.Unmarshal(planned, &cases) != nil {
			return p, ErrPage
		}
		if ev == nil || ev.CaseDigest != hashFact(cases) || report.Outcome != "SUCCESS" || !report.GroupStopped || !ev.Cleaned || !strings.HasSuffix(x.Version, "@"+ev.Build) || len(ev.Build) != 64 || x.Ordinal >= len(ev.Delta) || (x.Outcome != "FAIL" && x.Outcome != "PASS") || (x.Outcome == "PASS") != (ev.Delta[x.Ordinal] == 0) {
			p.Unknown++
		} else {
			x.Build = ev.Build
			if x.Outcome == "FAIL" {
				x.Error = "SIGNAL_MISMATCH"
				x.Symptom = fmt.Sprintf("%s delta=%d", strings.Split(x.Case, "/")[1], ev.Delta[x.Ordinal])
				x.Cluster = hashFact([]any{deployment, job, p.Rule, x.Version, x.Feature, x.Error, x.Symptom})
				members[x.Cluster] = append(members[x.Cluster], x)
			}
		}
		all = append(all, x)
	}
	if err = rows.Err(); err != nil {
		return p, err
	}
	if len(all) == 0 {
		return p, sql.ErrNoRows
	}
	if offset >= len(all) || len(members) > 100 {
		return p, ErrPage
	}
	for id, xs := range members {
		env := map[int64]bool{}
		for _, x := range xs {
			env[x.Environment] = true
		}
		p.Clusters[id] = SignalCluster{hashFact(xs), len(xs), len(env)}
	}
	p.Planned = len(all)
	p.Revision = hashFact(all)
	end := min(len(all), offset+6)
	p.Items = all[offset:end]
	if end < len(all) {
		p.Next = end
	}
	return p, nil
}
