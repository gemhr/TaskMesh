package mcpserver

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestTransportCredentials(t *testing.T) {
	client, read, subject := strings.Repeat("c", 40), strings.Repeat("r", 40), strings.Repeat("s", 40)
	cfg := Config{API: "http://127.0.0.1:8888", Host: "mcp.invalid", ClientToken: client, ReadToken: read, Grants: []Grant{{Subject: "tester", Token: subject, Expires: time.Now().Add(time.Hour)}}}
	h, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []struct {
		client, subject, origin string
		want                    int
	}{
		{"", subject, "", 401}, {client, "bad", "", 401}, {client, subject, "https://mismatch.invalid", 403},
	} {
		r := httptest.NewRequest("POST", "http://mcp.invalid/mcp", nil)
		r.Header.Set("Authorization", "Bearer "+v.subject)
		r.Header.Set("X-TaskMesh-Client", v.client)
		r.Header.Set("Origin", v.origin)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != v.want {
			t.Fatalf("got %d, want %d", w.Code, v.want)
		}
	}
	cfg.Grants[0].Expires = time.Now().Add(-time.Minute)
	h, err = New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "http://mcp.invalid/mcp", nil)
	r.Header.Set("Authorization", "Bearer "+subject)
	r.Header.Set("X-TaskMesh-Client", client)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 401 {
		t.Fatal(w.Code)
	}
}

func TestDownstreamResponseBound(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "\""+strings.Repeat("x", 256<<10)+"\"")
	}))
	defer upstream.Close()
	s := service{cfg: Config{API: upstream.URL}, client: upstream.Client()}
	code, body := s.call(context.Background(), "GET", "/", "", "", nil)
	if code != 0 || body != nil {
		t.Fatal("oversized response accepted")
	}
}
