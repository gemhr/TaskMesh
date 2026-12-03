package result

import (
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
)

func TestStage6V1ResultBodyKeepsCanonicalEvidence(t *testing.T) {
	for _, v := range []struct {
		outcome, expected string
		exit              int
		started           int64
	}{
		{"SUCCESS", "FINISHED", 0, 10}, {"EXIT_FAILED", "FINISHED", 7, 10}, {"TIMEOUT", "FAILED", -1, 10},
		{"CANCELLED", "CANCELLED", -1, 10}, {"START_FAILED", "FAILED", -1, 0}, {"OUTPUT_FAILED", "FAILED", 0, 10},
	} {
		d := ExecutionResult{Outcome: v.outcome, ExitCode: v.exit, EndedUS: 12, Stdout: "stdout.log", Stderr: "stderr.log", Truncated: true, GroupStopped: true}
		raw, err := json.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(raw)
		report := &pb.ExecutionReport{ProtocolVersion: 1, StartedUs: v.started, ResultBody: raw, ResultSha256: sum[:], StopReason: strings.Repeat("终", 85)}
		conclusion, err := Decode(report)
		if err != nil || conclusion != v.expected || len(raw) >= MaxBody || len(report.StopReason) != 255 {
			t.Fatal(report, conclusion, err)
		}
		a, err := Digest(report)
		if err != nil {
			t.Fatal(err)
		}
		b, err := Digest(report)
		if err != nil || a != b {
			t.Fatal("unstable report digest")
		}
		report.ResultBody = append(raw, []byte(strings.Repeat(" ", MaxBody-len(raw)+1))...)
		if _, err = Decode(report); err == nil {
			t.Fatal("oversize accepted")
		}
	}
}
