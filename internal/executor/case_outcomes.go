package executor

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"io"
	"os"
	"path/filepath"
)

func readCaseOutcomes(dir string, count int) []string {
	path := filepath.Join(dir, "case-results.json")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 4096 {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(raw) > 4096 {
		return nil
	}
	var outcomes []string
	if json.Unmarshal(raw, &outcomes) != nil || len(outcomes) > count {
		return nil
	}
	for _, v := range outcomes {
		switch v {
		case "PASS", "FAIL", "SKIPPED", "":
		default:
			return nil
		}
	}
	return outcomes
}

func completeCaseOutcomes(x []string, count int) bool {
	if len(x) != count {
		return false
	}
	for _, v := range x {
		if v == "" {
			return false
		}
	}
	return true
}

func readSignal(dir string, args, outcomes []string) *result.SignalEvidence {
	path := filepath.Join(dir, "ci-signal.json")
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() > 2048 || len(args) != len(outcomes)+1 {
		return nil
	}
	raw, err := os.ReadFile(path)
	var e result.SignalEvidence
	if err != nil || json.Unmarshal(raw, &e) != nil || e.Build != args[0] || len(e.Build) != 64 || !e.Cleaned || len(e.Delta) != len(outcomes) {
		return nil
	}
	for i, v := range e.Delta {
		if v < -10000 || v > 10000 || (v == 0 && outcomes[i] != "PASS") || (v != 0 && outcomes[i] != "FAIL") {
			return nil
		}
	}
	cases, _ := json.Marshal(args[1:])
	e.CaseDigest = fmt.Sprintf("%x", sha256.Sum256(cases))
	return &e
}
