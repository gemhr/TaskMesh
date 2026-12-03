//go:build !linux

package executor

import "os/exec"

func runnerSupported() bool                 { return false }
func configureProcess(*exec.Cmd)            {}
func terminateProcess(*exec.Cmd, bool) bool { return false }
func processExited(*exec.Cmd) bool          { return false }
func processTreeGone(*exec.Cmd) bool        { return false }
func observeProcess(*exec.Cmd) error        { return nil }
