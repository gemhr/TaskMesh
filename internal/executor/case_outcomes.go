package executor

import (
	"encoding/json"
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
