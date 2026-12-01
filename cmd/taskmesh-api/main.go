package main

import (
	"github.com/gemhr/TaskMesh/internal/api"
	"github.com/gemhr/TaskMesh/internal/platform/process"
)

func main() {
	process.Main("taskmesh-api", api.Run)
}
