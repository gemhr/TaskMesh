package main

import (
	"github.com/gemhr/TaskMesh/internal/controller"
	"github.com/gemhr/TaskMesh/internal/platform/process"
)

func main() {
	process.Main("taskmesh-controller", controller.Run)
}
