package mcpserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type CISource struct {
	Release                         *generation.SignalRelease
	Deployment, Tenant, Space, User string
	Job                             int64
	Revoked                         bool
	Expires                         time.Time
}
type Grant struct {
	Sources   []CISource
	Subject   string
	Token     string
	Resources []int64
	High      bool
	Submit    bool
	Stop      bool
	Expires   time.Time
}
type Config struct {
	Deployment                                                        string
	API, ReadToken, SubmitToken, StopToken, Host, Origin, ClientToken string
	Grants                                                            []Grant
}
type principalKey struct{}
type Job struct {
	ID          int64  `json:"job_id"`
	SubmittedBy string `json:"submission_operation_id"`
}
type Submit struct {
	Operation  string   `json:"operation_id"`
	Resource   int64    `json:"resource_id"`
	Capability string   `json:"capability"`
	Version    string   `json:"version"`
	Cases      []string `json:"cases,omitempty"`
	Priority   string   `json:"priority,omitempty"`
}
type Stop struct {
	Job
	Operation string `json:"operation_id"`
	Reason    string `json:"reason"`
}
type Cases struct {
	Job
	Unit    int64 `json:"unit_id"`
	Attempt int64 `json:"attempt_id"`
	After   *int  `json:"after,omitempty"`
	Limit   int   `json:"limit,omitempty"`
}

var identity = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_-]{0,95}$")
var capability = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,63}$")

func key(subject, kind, op string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(subject+"\x00"+kind+"\x00"+op)))
}

type service struct {
	cfg     Config
	client  *http.Client
	writes  chan struct{}
	metrics *observability.Metrics
}

func New(cfg Config, metrics *observability.Metrics) (http.Handler, error) {
	endpoint, err := url.Parse(cfg.API)
	if err != nil || endpoint.Host == "" || (endpoint.Scheme != "https" && endpoint.Scheme != "http") || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || (endpoint.Path != "" && endpoint.Path != "/") || len(cfg.ReadToken) < 32 || len(cfg.ClientToken) < 32 || cfg.Host == "" || len(cfg.Grants) == 0 || len(cfg.Grants) > 256 {
		return nil, fmt.Errorf("invalid MCP service configuration")
	}
	cfg.API = strings.TrimRight(cfg.API, "/")
	subjects := map[string]bool{}
	tokens := map[string]bool{}
	for _, t := range []string{cfg.ReadToken, cfg.SubmitToken, cfg.StopToken, cfg.ClientToken} {
		if t != "" && (len(t) < 32 || tokens[t]) {
			return nil, fmt.Errorf("invalid downstream credential configuration")
		}
		tokens[t] = true
	}
	for _, g := range cfg.Grants {
		if !identity.MatchString(g.Subject) || subjects[g.Subject] || len(g.Token) < 32 || tokens[g.Token] || g.Expires.IsZero() || len(g.Resources) > 256 || (g.Submit && len(cfg.SubmitToken) < 32) || (g.Stop && len(cfg.StopToken) < 32) {
			return nil, fmt.Errorf("invalid MCP grant configuration")
		}
		for _, id := range g.Resources {
			if id < 1 {
				return nil, fmt.Errorf("invalid grant resource")
			}
		}
		subjects[g.Subject] = true
		tokens[g.Token] = true
	}
	s := service{cfg: cfg, metrics: metrics, writes: make(chan struct{}, 2), client: &http.Client{Timeout: 7 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	server := mcp.NewServer(&mcp.Implementation{Name: "taskmesh", Version: "1.0.0"}, nil)
	if cfg.Deployment != "" {
		mcp.AddTool(server, &mcp.Tool{Name: "get_ci_evidence", Description: "读取指定批次信号测试结果和故障簇。Next 非零时继续用 offset 查询。"}, s.signal)
	}
	mcp.AddTool(server, &mcp.Tool{Name: "submit_job", Description: "提交授权范围内的单版本任务。未知时只读核对原操作。"}, s.submit)
	mcp.AddTool(server, &mcp.Tool{Name: "get_submission", Description: "只读核对当前主体的原操作及计划，返回受理的 Job，不保证生成完成。"}, s.lookup)
	mcp.AddTool(server, &mcp.Tool{Name: "get_job_status", Description: "查询由当前主体实际提交的 Job。"}, s.status)
	mcp.AddTool(server, &mcp.Tool{Name: "get_case_results", Description: "按序号分页查询自己提交任务的不可变用例结果。"}, s.cases)
	mcp.AddTool(server, &mcp.Tool{Name: "stop_job", Description: "对当前主体提交的 Job 发起正式停止。回执仅确认接纳。"}, s.stop)
	transport := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	slots := make(chan struct{}, 16)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		finish := metrics.Start("mcp_request")
		if r.Host != cfg.Host || (r.Header.Get("Origin") != "" && r.Header.Get("Origin") != cfg.Origin) {
			finish("forbidden")
			w.WriteHeader(403)
			return
		}
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		actual := sha256.Sum256([]byte(token))
		var grant Grant
		for _, g := range cfg.Grants {
			expected := sha256.Sum256([]byte(g.Token))
			if subtle.ConstantTimeCompare(expected[:], actual[:]) == 1 {
				grant = g
			}
		}
		clientCredential := sha256.Sum256([]byte(r.Header.Get("X-TaskMesh-Client")))
		expectedClient := sha256.Sum256([]byte(cfg.ClientToken))
		if subtle.ConstantTimeCompare(clientCredential[:], expectedClient[:]) != 1 || !ok || grant.Subject == "" || !time.Now().Before(grant.Expires) {
			finish("unauthorized")
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(401)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			finish("overloaded")
			w.WriteHeader(429)
			return
		}
		leave := metrics.Active("mcp_requests")
		defer leave()
		ctx, cancel := context.WithTimeout(r.Context(), 9*time.Second)
		defer cancel()
		r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
		transport.ServeHTTP(w, r.WithContext(context.WithValue(ctx, principalKey{}, grant)))
		finish("handled")
	})
	return mux, nil
}

type reply struct {
	State string          `json:"state"`
	Data  json.RawMessage `json:"data,omitempty"`
	Retry bool            `json:"retry_same_operation,omitempty"`
}

func (s service) result(state string, data json.RawMessage, failed, retry bool) (*mcp.CallToolResult, any, error) {
	s.metrics.Event("mcp_tool_result", strings.ToLower(state), 1)
	raw, _ := json.Marshal(reply{state, data, retry})
	return &mcp.CallToolResult{IsError: failed, StructuredContent: reply{state, data, retry}, Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}}}, nil, nil
}
func (s service) call(ctx context.Context, method, path, token, op string, body any) (int, json.RawMessage) {
	done := s.metrics.Start("mcp_downstream")
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, method, s.cfg.API+path, bytes.NewReader(raw))
	if err != nil {
		done("error")
		return 0, nil
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	if op != "" {
		req.Header.Set("Idempotency-Key", op)
		// 变更请求由调用方决定何时使用原业务 Operation ID 重放。
		req.GetBody = nil
	}
	res, err := s.client.Do(req)
	if err != nil {
		done("error")
		return 0, nil
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, (256<<10)+1))
	if err != nil || len(data) > 256<<10 {
		done("response_limit")
		return 0, nil
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 && !json.Valid(data) {
		done("invalid_response")
		return 0, nil
	}
	done(fmt.Sprint(res.StatusCode/100, "xx"))
	return res.StatusCode, data
}
func (s service) ownership(ctx context.Context, g Grant, j Job) string {
	if j.ID < 1 || !identity.MatchString(j.SubmittedBy) {
		return "INVALID"
	}
	status, raw := s.call(ctx, "GET", "/v1/shared-job-operations/"+key(g.Subject, "submit", j.SubmittedBy), s.cfg.ReadToken, "", nil)
	if status == 429 {
		return "OVERLOADED"
	}
	if status == 404 {
		return "NOT_FOUND"
	}
	var data struct {
		JobID int64 `json:"job_id"`
	}
	if status != 200 || json.Unmarshal(raw, &data) != nil {
		return "UNAVAILABLE"
	}
	if data.JobID != j.ID {
		return "NOT_FOUND"
	}
	return ""
}
func (s service) respond(code int, data json.RawMessage, mutation bool) (*mcp.CallToolResult, any, error) {
	if code == 200 || code == 202 {
		state := "OK"
		if code == 202 {
			state = "ACCEPTED"
		}
		return s.result(state, data, false, false)
	}
	switch code {
	case 400:
		return s.result("INVALID", nil, true, false)
	case 401, 403:
		return s.result("FORBIDDEN", nil, true, false)
	case 404:
		return s.result("NOT_FOUND", nil, true, false)
	case 409:
		return s.result("CONFLICT", nil, true, false)
	case 429:
		return s.result("OVERLOADED", nil, true, mutation)
	}
	if mutation {
		s.metrics.Event("mcp_tool", "unknown", 1)
		return s.result("UNKNOWN", nil, true, true)
	}
	return s.result("UNAVAILABLE", nil, true, false)
}
func (s service) lookup(ctx context.Context, _ *mcp.CallToolRequest, x Submit) (*mcp.CallToolResult, any, error) {
	g, _ := ctx.Value(principalKey{}).(Grant)
	if !g.Submit || !slices.Contains(g.Resources, x.Resource) || (x.Priority == "HIGH" && !g.High) {
		return s.result("FORBIDDEN", nil, true, false)
	}
	if !identity.MatchString(x.Operation) {
		return s.result("INVALID", nil, true, false)
	}
	submitted := x
	if x.Priority == "NORMAL" {
		x.Priority = ""
	}
	digest, err := generation.PlanDigest(generation.Plan{Environments: []generation.EnvironmentPlan{{Source: "MANUAL", ResourceType: "controlled-sql", Capability: x.Capability, Versions: []string{x.Version}, ResourceIDs: []int64{x.Resource}, Priority: x.Priority, Cases: x.Cases}}})
	if err != nil {
		return s.result("INVALID", nil, true, false)
	}
	code, raw := s.call(ctx, "GET", "/v1/shared-job-operations/"+key(g.Subject, "submit", x.Operation), s.cfg.ReadToken, "", nil)
	if code != 200 {
		return s.respond(code, raw, false)
	}
	var record struct {
		Digest string `json:"request_digest"`
		Job    int64  `json:"job_id"`
	}
	if json.Unmarshal(raw, &record) != nil || record.Job <= 0 || record.Digest == "" {
		return s.result("UNAVAILABLE", nil, true, false)
	}
	if record.Digest != digest {
		return s.result("CONFLICT", nil, true, false)
	}
	var proof map[string]any
	if json.Unmarshal(raw, &proof) != nil {
		return s.result("UNAVAILABLE", nil, true, false)
	}
	proof["submission"] = submitted
	proof["job_id"] = record.Job
	raw, _ = json.Marshal(proof)
	return s.respond(code, raw, false)
}

func (s service) submit(ctx context.Context, _ *mcp.CallToolRequest, x Submit) (*mcp.CallToolResult, any, error) {
	s.metrics.Event("mcp_tool", "submit", 1)
	g, _ := ctx.Value(principalKey{}).(Grant)
	if x.Capability == "ci-signal" {
		ok := false
		for _, src := range g.Sources {
			r := src.Release
			if r != nil && src.Job == r.Job && src.Deployment == s.cfg.Deployment && r.Deployment == src.Deployment && !src.Revoked && time.Now().Before(src.Expires) &&
				r.Resource == x.Resource && x.Version == "fix@"+r.Build && len(x.Cases) == 1 && x.Cases[0] == r.Case && (x.Priority == "" || x.Priority == "NORMAL") {
				ok = true
			}
		}
		if !ok {
			return s.result("FORBIDDEN", nil, true, false)
		}
	}
	if !g.Submit || !slices.Contains(g.Resources, x.Resource) || (x.Priority == "HIGH" && !g.High) {
		return s.result("FORBIDDEN", nil, true, false)
	}
	if !identity.MatchString(x.Operation) || !capability.MatchString(x.Capability) || strings.TrimSpace(x.Version) == "" || len(x.Version) > 256 || len(x.Cases) > 100 || (x.Priority != "" && x.Priority != "NORMAL" && x.Priority != "LOW" && x.Priority != "HIGH") {
		return s.result("INVALID", nil, true, false)
	}
	for _, v := range x.Cases {
		if strings.TrimSpace(v) == "" || len(v) > 256 {
			return s.result("INVALID", nil, true, false)
		}
	}
	select {
	case s.writes <- struct{}{}:
		defer func() { <-s.writes }()
	default:
		return s.result("OVERLOADED", nil, true, true)
	}
	env := map[string]any{"source": "MANUAL", "resource_type": "controlled-sql", "capability": x.Capability, "versions": []string{x.Version}, "resource_ids": []int64{x.Resource}, "priority": x.Priority, "cases": x.Cases}
	c, d := s.call(ctx, "POST", "/v1/shared-jobs", s.cfg.SubmitToken, key(g.Subject, "submit", x.Operation), map[string]any{"environments": []any{env}})
	return s.respond(c, d, true)
}

type SignalQuery struct {
	ID         int64  `json:"job_id"`
	Offset     int    `json:"offset,omitempty"`
	Deployment string `json:"deployment"`
	Tenant     string `json:"tenant_id"`
	Space      string `json:"space_id"`
	User       string `json:"user_id"`
	Operation  string `json:"submission_operation_id,omitempty"`
}

func (s service) signal(ctx context.Context, _ *mcp.CallToolRequest, x SignalQuery) (*mcp.CallToolResult, any, error) {
	g, _ := ctx.Value(principalKey{}).(Grant)
	if x.ID < 1 || x.Offset < 0 || x.Deployment == "" || x.Deployment != s.cfg.Deployment || x.User == "" || x.Space == "" || x.Tenant == "" {
		return s.result("FORBIDDEN", nil, true, false)
	}
	allowed := false
	var release *generation.SignalRelease
	for _, src := range g.Sources {
		if src.Deployment == x.Deployment && src.Job == x.ID && src.Tenant == x.Tenant && src.Space == x.Space && src.User == x.User && !src.Revoked && time.Now().Before(src.Expires) {
			allowed = true
			if r := src.Release; r != nil && r.Deployment == x.Deployment && r.Job == x.ID {
				release = r
			}
		}
	}
	if !allowed && (x.Operation == "" || s.ownership(ctx, g, Job{x.ID, x.Operation}) != "") {
		return s.result("FORBIDDEN", nil, true, false)
	}
	code, raw := s.call(ctx, "GET", fmt.Sprintf("/v1/jobs/%d/signal?offset=%d", x.ID, x.Offset), s.cfg.ReadToken, "", nil)
	if code == 200 && release != nil {
		var page map[string]json.RawMessage
		if json.Unmarshal(raw, &page) != nil {
			return s.result("UNAVAILABLE", nil, true, false)
		}
		page["Release"], _ = json.Marshal(release)
		raw, _ = json.Marshal(page)
	}
	return s.respond(code, raw, false)
}

func (s service) status(ctx context.Context, _ *mcp.CallToolRequest, x Job) (*mcp.CallToolResult, any, error) {
	s.metrics.Event("mcp_tool", "status", 1)
	g, _ := ctx.Value(principalKey{}).(Grant)
	if state := s.ownership(ctx, g, x); state != "" {
		return s.result(state, nil, true, false)
	}
	c, d := s.call(ctx, "GET", fmt.Sprintf("/v1/jobs/%d", x.ID), s.cfg.ReadToken, "", nil)
	return s.respond(c, d, false)
}
func (s service) cases(ctx context.Context, _ *mcp.CallToolRequest, x Cases) (*mcp.CallToolResult, any, error) {
	s.metrics.Event("mcp_tool", "cases", 1)
	after := -1
	if x.After != nil {
		after = *x.After
	}
	if x.Limit == 0 {
		x.Limit = 50
	}
	if x.Unit < 1 || x.Attempt < 1 || after < -1 || x.Limit < 1 || x.Limit > 100 {
		return s.result("INVALID", nil, true, false)
	}
	g, _ := ctx.Value(principalKey{}).(Grant)
	if state := s.ownership(ctx, g, x.Job); state != "" {
		return s.result(state, nil, true, false)
	}
	c, d := s.call(ctx, "GET", fmt.Sprintf("/v1/jobs/%d/units/%d/attempts/%d/cases?after=%d&limit=%d", x.ID, x.Unit, x.Attempt, after, x.Limit), s.cfg.ReadToken, "", nil)
	return s.respond(c, d, false)
}
func (s service) stop(ctx context.Context, _ *mcp.CallToolRequest, x Stop) (*mcp.CallToolResult, any, error) {
	s.metrics.Event("mcp_tool", "stop", 1)
	g, _ := ctx.Value(principalKey{}).(Grant)
	if !g.Stop {
		return s.result("FORBIDDEN", nil, true, false)
	}
	if !identity.MatchString(x.Operation) || strings.TrimSpace(x.Reason) == "" || len(x.Reason) > 255 {
		return s.result("INVALID", nil, true, false)
	}
	if state := s.ownership(ctx, g, x.Job); state != "" {
		return s.result(state, nil, true, false)
	}
	select {
	case s.writes <- struct{}{}:
		defer func() { <-s.writes }()
	default:
		return s.result("OVERLOADED", nil, true, true)
	}
	c, d := s.call(ctx, "POST", fmt.Sprintf("/v1/jobs/%d/cancel", x.ID), s.cfg.StopToken, key(g.Subject, "stop", x.Operation), map[string]string{"reason": x.Reason})
	return s.respond(c, d, true)
}
