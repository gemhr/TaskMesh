package result

// ExecutionResult is the exact Stage6 Journal JSON format.
type SignalEvidence struct {
	Build      string
	CaseDigest string
	Delta      []int
	Cleaned    bool
}

type ExecutionResult struct {
	Signal         *SignalEvidence `json:"Signal,omitempty"`
	Outcome        string
	ExitCode       int
	EndedUS        int64
	Stdout, Stderr string
	Truncated      bool
	GroupStopped   bool
	CaseOutcomes   []string `json:"CaseOutcomes,omitempty"`
}
