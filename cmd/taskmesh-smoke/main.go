package main

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func main() {
	if len(os.Args) != 3 || !regexp.MustCompile(`^[a-z0-9]{8,24}$`).MatchString(os.Args[2]) {
		fmt.Fprintln(os.Stderr, "usage: taskmesh-smoke PHASE RUN_ID (8-24 lowercase letters/digits)")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, os.Args[1]+":", err)
		os.Exit(1)
	}
}

func run(phase, id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	switch phase {
	case "mysql-before", "mysql-after":
		return mysqlSmoke(ctx, id, phase == "mysql-before")
	case "rabbit-before", "rabbit-after":
		return rabbitSmoke(ctx, id, phase == "rabbit-before")
	case "journal-before", "journal-after":
		return journalSmoke(ctx, id, phase == "journal-before")
	case "rpc-unavailable":
		target := os.Getenv("TASKMESH_CONTROLLER_TARGET")
		for _, check := range []struct {
			wait bool
			code codes.Code
		}{{false, codes.Unavailable}, {true, codes.DeadlineExceeded}} {
			callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, err := control.Identify(callCtx, target, check.wait)
			cancel()
			if status.Code(err) != check.code {
				return fmt.Errorf("expected gRPC %s, got %v", check.code, err)
			}
			fmt.Printf("gRPC controller unreachable wait_for_ready=%t code=%s\n", check.wait, check.code)
		}
		return nil
	default:
		return fmt.Errorf("unknown phase %q", phase)
	}
}
