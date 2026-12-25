package mcpserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSignalScopeAndReadOnlyRecovery(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "GET" {
			t.Error(r.Method)
		}
		switch r.URL.Path {
		case "/v1/jobs/1/signal":
			w.Write([]byte("{}"))
		case "/v1/shared-job-operations/" + key("member", "submit", "old"):
			w.Write([]byte(`{"request_digest":"mismatch","job_id":1}`))
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	s := service{cfg: Config{API: srv.URL, Deployment: "lab"}, client: srv.Client()}
	src := CISource{Deployment: "lab", Job: 1, Tenant: "t", Space: "team", User: "member", Expires: time.Now().Add(time.Minute)}
	g := Grant{Subject: "member", Sources: []CISource{src}, Resources: []int64{1}}
	ctx := context.WithValue(context.Background(), principalKey{}, g)
	q := SignalQuery{ID: 1, Deployment: "lab", Tenant: "t", Space: "team", User: "member"}
	first, _, _ := s.signal(ctx, nil, q)
	if first.IsError {
		t.Fatal("valid source")
	}
	for i := 0; i < 7; i++ {
		x := q
		switch i {
		case 0:
			x.User = "other"
		case 1:
			x.Tenant = "other"
		case 2:
			x.Space = "other"
		case 3:
			x.ID++
		case 4:
			x.Deployment = "other"
		case 5:
			g.Sources[0].Revoked = true
		case 6:
			g.Sources[0] = src
			g.Sources[0].Expires = time.Now().Add(-time.Minute)
		}
		res, _, _ := s.signal(ctx, nil, x)
		if !res.IsError {
			t.Fatal(i)
		}
	}
	if calls.Load() != 1 {
		t.Fatal("unauthorized read")
	}
	x := Submit{Resource: 1, Operation: "old", Capability: "ci-signal", Version: "fix@" + strings.Repeat("a", 64), Cases: []string{"rx/gain/1"}}
	res, _, _ := s.lookup(ctx, nil, x)
	if !res.IsError || calls.Load() != 1 {
		t.Fatal("read grant used for recovery")
	}
	g.Submit = true
	ctx = context.WithValue(context.Background(), principalKey{}, g)
	for op, state := range map[string]string{"old": "CONFLICT", "missing": "NOT_FOUND"} {
		x.Operation = op
		res, _, _ = s.lookup(ctx, nil, x)
		if res.StructuredContent.(reply).State != state {
			t.Fatal(res.StructuredContent)
		}
	}
	g.Subject = "other"
	res, _, _ = s.lookup(context.WithValue(context.Background(), principalKey{}, g), nil, Submit{Resource: 1, Operation: "old", Capability: x.Capability, Version: x.Version, Cases: x.Cases})
	if res.StructuredContent.(reply).State != "NOT_FOUND" {
		t.Fatal(res.StructuredContent)
	}
}
