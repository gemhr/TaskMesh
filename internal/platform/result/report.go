package result

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"google.golang.org/protobuf/proto"
)

const Version = 1
const MaxBody = 4096

// Digest applies the v1 canonical protobuf encoding to immutable business facts.
func Digest(report *pb.ExecutionReport) ([sha256.Size]byte, error) {
	var digest [sha256.Size]byte
	if report == nil || len(report.ProtoReflect().GetUnknown()) != 0 {
		return digest, errors.New("unknown report fields")
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(report)
	if err != nil {
		return digest, err
	}
	return sha256.Sum256(raw), nil
}

// Decode verifies the original Stage6 bytes and maps the local outcome to Attempt semantics.
func Decode(r *pb.ExecutionReport) (string, error) {
	raw := r.GetResultBody()
	if len(raw) == 0 || len(raw) > MaxBody {
		return "", errors.New("invalid execution result size")
	}
	digest := sha256.Sum256(raw)
	if !bytes.Equal(digest[:], r.GetResultSha256()) {
		return "", errors.New("original result digest mismatch")
	}
	var x ExecutionResult
	if err := json.Unmarshal(raw, &x); err != nil {
		return "", err
	}
	canonical, err := json.Marshal(x)
	if err != nil || !bytes.Equal(canonical, raw) {
		return "", errors.New("invalid Stage6 result encoding")
	}
	started := r.GetStartedUs()
	if !x.GroupStopped || x.EndedUS <= 0 || started < 0 || started > x.EndedUS || x.ExitCode < -1 ||
		(x.Stdout != "" && x.Stdout != "stdout.log") || (x.Stderr != "" && x.Stderr != "stderr.log") {
		return "", errors.New("result lacks valid execution evidence")
	}
	switch x.Outcome {
	case "SUCCESS":
		if started > 0 && x.ExitCode == 0 {
			return "FINISHED", nil
		}
	case "EXIT_FAILED":
		if started > 0 && x.ExitCode > 0 {
			return "FINISHED", nil
		}
		if started > 0 && x.ExitCode == -1 {
			return "FAILED", nil
		}
	case "CANCELLED":
		if started > 0 {
			return "CANCELLED", nil
		}
	case "START_FAILED":
		if started == 0 && x.ExitCode == -1 {
			return "FAILED", nil
		}
	case "TIMEOUT", "START_FACT_FAILED", "STOP_FACT_FAILED", "OUTPUT_FAILED":
		return "FAILED", nil
	}
	return "", errors.New("unsupported or inconsistent execution outcome")
}

const ErrorDomain = "taskmesh.result"
const CurrentSessionInvalid = "CURRENT_SESSION_INVALID"

// IsStartFailure reads a body already checked by Decode.
func IsStartFailure(body []byte) bool {
	var r ExecutionResult
	return json.Unmarshal(body, &r) == nil && r.Outcome == "START_FAILED"
}
