package result

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

const (
	NeverStarted     = "NEVER_STARTED"
	LinuxGroupExited = "LINUX_GROUP_EXITED"
	Safe             = "SAFE"
	ResourcePending  = "RESOURCE_PENDING"
)

type SafetyStop struct {
	RequestID string `json:"request_id"`
	Version   int64  `json:"version"`
	Source    string `json:"source"`
}

type ProcessObservation struct {
	PID        int   `json:"pid"`
	RootExited bool  `json:"root_exited"`
	RootReaped bool  `json:"root_reaped"`
	GroupGone  bool  `json:"group_gone"`
	TermSent   bool  `json:"term_sent"`
	KillSent   bool  `json:"kill_sent"`
	ObservedUS int64 `json:"observed_us"`
}

type SafetyEvidence struct {
	Version          int                 `json:"version"`
	Kind             string              `json:"kind"`
	Scope            string              `json:"scope"`
	JobID            int64               `json:"job_id"`
	UnitID           int64               `json:"unit_id"`
	AttemptID        int64               `json:"attempt_id"`
	ExecutorID       string              `json:"executor_id"`
	VolumeID         string              `json:"volume_id"`
	OriginalEpoch    int64               `json:"original_epoch"`
	OriginalInstance string              `json:"original_instance"`
	LaunchID         string              `json:"launch_id"`
	GateClosed       bool                `json:"gate_closed"`
	Stop             *SafetyStop         `json:"stop,omitempty"`
	Observation      *ProcessObservation `json:"observation,omitempty"`
}

func (e SafetyEvidence) ID() string {
	id := sha256.Sum256([]byte(fmt.Sprintf("taskmesh-safety-v1:%s:%d:%s", e.VolumeID, e.AttemptID, e.LaunchID)))
	return hex.EncodeToString(id[:])
}

func DecodeSafety(id string, body, digest []byte) (SafetyEvidence, error) {
	var e SafetyEvidence
	if len(body) == 0 || len(body) > MaxBody || len(id) != 64 {
		return e, errors.New("invalid safety evidence size")
	}
	sum := sha256.Sum256(body)
	if !bytes.Equal(sum[:], digest) {
		return e, errors.New("original safety digest mismatch")
	}
	if err := json.Unmarshal(body, &e); err != nil {
		return e, err
	}
	canonical, err := json.Marshal(e)
	if err != nil || !bytes.Equal(canonical, body) || e.ID() != id || e.Version != 1 || !e.GateClosed ||
		e.JobID < 1 || e.UnitID < 1 || e.AttemptID < 1 || e.OriginalEpoch < 1 {
		return e, errors.New("invalid canonical safety evidence")
	}
	if s := e.Stop; s != nil && (len(s.RequestID) == 0 || len(s.RequestID) > 128 || s.Version < 1 || (s.Source != "OPERATOR" && s.Source != "PLANNER")) {
		return e, errors.New("invalid stop identity")
	}
	switch e.Kind {
	case NeverStarted:
		if e.Scope == "LOCAL_LAUNCH_GATE" && e.Observation == nil {
			return e, nil
		}
	case LinuxGroupExited:
		o := e.Observation
		if e.Scope == "MANAGED_LINUX_PROCESS_GROUP" && o != nil && o.PID > 0 && o.ObservedUS > 0 && o.RootExited && o.RootReaped && o.GroupGone {
			return e, nil
		}
	}
	return e, errors.New("safety evidence does not prove its declared scope")
}
