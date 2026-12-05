package session

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

func wp2OpsSnapshot(t *testing.T, ctx context.Context, dir, label, route string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, "GET", "http://"+os.Getenv("TASKMESH_HTTP_ADDR")+"/v1/ops/"+route, nil)
	must(t, err)
	req.Header.Set("Authorization", "Bearer "+os.Getenv("TASKMESH_OPS_READ_TOKEN"))
	resp, err := http.DefaultClient.Do(req)
	must(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	must(t, err)
	if resp.StatusCode != http.StatusOK || !json.Valid(body) {
		t.Fatal(fmt.Sprintf("%s: %d %s", route, resp.StatusCode, body))
	}
	must(t, os.WriteFile(filepath.Join(dir, label+".json"), body, 0600))
}
