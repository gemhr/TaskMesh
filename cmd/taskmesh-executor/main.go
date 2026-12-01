package main

import (
	"github.com/gemhr/TaskMesh/internal/executor"
	"github.com/gemhr/TaskMesh/internal/platform/process"
)

func main() {
	process.Main("taskmesh-executor", executor.Run)
}
