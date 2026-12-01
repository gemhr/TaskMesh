# Protobuf 目录约定

按 `proto/taskmesh/<域>/v1/` 保存版本化的 `.proto` 定义，生成的 Go 包放到 `gen/taskmesh/<域>/v1/`。每份定义使用匹配的 `go_package`，例如 `github.com/gemhr/TaskMesh/gen/taskmesh/control/v1`。生成命令见根目录 README。
