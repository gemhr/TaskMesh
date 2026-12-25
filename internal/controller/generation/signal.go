package generation

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
)

// SignalRelease 由受信发布操作员在 Executor 离线准备时导入，不提供任意程序或路径参数。
type SignalRelease struct {
	Deployment, Artifact, Build, Original, Cluster, Revision string
	Job, Resource                                            int64
	Case                                                     string
}

func (r SignalRelease) Import(raw []byte) (string, error) {
	var gains map[string]int
	hex := regexp.MustCompile("^[a-f0-9]{64}$")
	if !resourceLabel.MatchString(r.Deployment) || !hex.MatchString(r.Original) || !hex.MatchString(r.Cluster) || !hex.MatchString(r.Revision) ||
		r.Job < 1 || r.Resource < 1 || r.Artifact != "artifacts/signal.json" || r.Build == r.Original || !regexp.MustCompile("^(rx|tx)/(gain|offset)/[0-9]{1,2}$").MatchString(r.Case) ||
		len(raw) > 1024 || fmt.Sprintf("%x", sha256.Sum256(raw)) != r.Build || json.Unmarshal(raw, &gains) != nil || len(gains) != 2 {
		return "", errors.New("invalid signal release")
	}
	for _, k := range []string{"rx", "tx"} {
		v, ok := gains[k]
		if !ok || v < -99 || v > 99 {
			return "", errors.New("invalid gain")
		}
	}
	canonical, _ := json.Marshal(gains)
	if string(canonical) != string(raw) {
		return "", errors.New("noncanonical signal input")
	}
	return PlanDigest(Plan{Environments: []EnvironmentPlan{{Source: "MANUAL", ResourceType: "controlled-sql", Capability: "ci-signal", Versions: []string{"fix@" + r.Build}, ResourceIDs: []int64{r.Resource}, Cases: []string{r.Case}}}})
}
