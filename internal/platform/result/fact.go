package result

// ExecutionResult is the exact Stage6 Journal JSON format.
type ExecutionResult struct {
	Outcome        string
	ExitCode       int
	EndedUS        int64
	Stdout, Stderr string
	Truncated      bool
	GroupStopped   bool
	CaseOutcomes   []string `json:"CaseOutcomes,omitempty"`
}
