// 离线发布工具。运维人员核准来源、摘要、目标与原始批次后，从标准输入导入单个 JSON 文件。
package main

import (
	"encoding/json"
	"fmt"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"io"
	"os"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "signal import rejected")
		os.Exit(1)
	}
}
func run() error {
	var r generation.SignalRelease
	if len(os.Args) != 2 {
		return fmt.Errorf("release metadata required")
	}
	meta, err := os.ReadFile(os.Args[1])
	if err != nil {
		return err
	}
	if err = json.Unmarshal(meta, &r); err != nil {
		return err
	}
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 1025))
	if err != nil {
		return err
	}
	key, err := r.Import(raw)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(r.Build+".json", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0400)
	if err != nil {
		return err
	}
	_, err = f.Write(raw)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{key: map[string]any{"0": map[string]any{"Executable": "ci_signal.py", "Args": []string{r.Build, r.Case}, "TimeoutSeconds": 10}}})
}
