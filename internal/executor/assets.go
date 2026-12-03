package executor

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/journal"
)

type executionConfig struct {
	root   string
	slots  int
	assets map[string]map[int]asset
	runner executionRunner
}

type asset struct {
	Executable     string
	Args           []string
	TimeoutSeconds int
}

func loadExecutionConfig() (executionConfig, error) {
	var c executionConfig
	path := os.Getenv("TASKMESH_EXECUTION_ASSETS")
	if path == "" {
		return c, nil
	}
	if !runnerSupported() {
		return c, errors.New("正式执行目前要求 Linux 进程组")
	}
	f, err := os.Open(path)
	if err != nil {
		return c, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 1<<20+1))
	if err != nil {
		return c, err
	}
	if len(data) > 1<<20 {
		return c, errors.New("执行资产映射超出限制")
	}
	if err = json.Unmarshal(data, &c.assets); err != nil {
		return c, err
	}
	c.root = os.Getenv("TASKMESH_EXECUTION_ROOT")
	if !filepath.IsAbs(c.root) {
		return c, errors.New("执行工作根目录必须为绝对路径")
	}
	if err = os.MkdirAll(c.root, 0700); err != nil {
		return c, err
	}
	c.root, err = filepath.EvalSymlinks(c.root)
	if err != nil {
		return c, err
	}
	dir, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return c, err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return c, err
	}
	for digest, plans := range c.assets {
		if len(digest) != 64 {
			return c, errors.New("非法 Manifest 摘要")
		}
		for key, a := range plans {
			if a.TimeoutSeconds < 1 || a.TimeoutSeconds > 24*60*60 || key < 0 || !filepath.IsLocal(a.Executable) {
				return c, errors.New("不合法的执行资产")
			}
			resolved, err := filepath.EvalSymlinks(filepath.Join(dir, a.Executable))
			if err != nil {
				return c, err
			}
			relative, err := filepath.Rel(dir, resolved)
			if err != nil || !filepath.IsLocal(relative) {
				return c, errors.New("执行资产越过配置目录")
			}
			st, err := os.Stat(resolved)
			if err != nil {
				return c, err
			}
			if !st.Mode().IsRegular() || st.Mode().Perm()&0111 == 0 {
				return c, fmt.Errorf("不可执行资产 %q", relative)
			}
			for _, arg := range a.Args {
				if strings.ContainsRune(arg, 0) {
					return c, errors.New("无效资产参数")
				}
			}
			a.Executable = resolved
			plans[key] = a
		}
	}
	c.slots = 1
	if slots := os.Getenv("TASKMESH_EXECUTION_SLOTS"); slots != "" {
		c.slots, err = strconv.Atoi(slots)
		if err != nil || c.slots < 1 || c.slots > 32 {
			return c, errors.New("执行 Slot 范围为 1–32")
		}
	}
	return c, nil
}

func (c executionConfig) asset(x journal.Receipt) (runSpec, bool) {
	a, ok := c.assets[x.Envelope.Digest][x.Envelope.PlanKey]
	return runSpec{executable: a.Executable, args: a.Args, timeout: time.Duration(a.TimeoutSeconds) * time.Second}, ok
}
