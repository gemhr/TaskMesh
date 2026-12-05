package observability

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (m *Metrics) request(transport, operation string) func(string, string) {
	start := time.Now()
	active := m.inflight.WithLabelValues(transport, operation)
	active.Inc()
	return func(code, outcome string) {
		active.Dec()
		m.requests.WithLabelValues(transport, operation, code, outcome).Inc()
		m.requestDuration.WithLabelValues(transport, operation, outcome).Observe(time.Since(start).Seconds())
	}
}

func (m *Metrics) HTTP() gin.HandlerFunc {
	return func(c *gin.Context) {
		route := c.FullPath()
		if route == "" {
			route = "unmatched"
		}
		end := m.request("http", route)
		c.Request = c.Request.WithContext(WithMetrics(c.Request.Context(), m))
		c.Next()
		code := c.Writer.Status()
		outcome := "ok"
		if code >= 500 {
			outcome = "error"
		} else if code >= 400 {
			outcome = "rejected"
		}
		end(strconv.Itoa(code), outcome)
	}
}

func rpcOperation(method string, request any) string {
	name := method[strings.LastIndexByte(method, '/')+1:]
	switch name {
	case "Identify", "RegisterExecutor", "Heartbeat", "RecordReceipt", "ReconcileExecution", "AuthorizeStart", "ReportExecution", "GetExecutionControl", "ReportStopEvidence":
		return name
	case "AccessResource":
		if renew, ok := request.(interface{ GetRenew() bool }); ok && renew.GetRenew() {
			return "RenewResource"
		}
		return name
	default:
		return "other"
	}
}

func RPCOutcome(err error) string {
	switch status.Code(err) {
	case codes.OK:
		return "ok"
	case codes.ResourceExhausted:
		switch status.Convert(err).Message() {
		case "executor lease admission timed out":
			return "wait_timeout"
		case "executor control overloaded":
			return "admission_rejected"
		default:
			return "exhausted"
		}
	case codes.Canceled:
		return "cancelled"
	case codes.DeadlineExceeded:
		return "timeout"
	case codes.Unavailable:
		if status.Convert(err).Message() == "executor session database unavailable" {
			return "database_unavailable"
		}
		return "unavailable"
	case codes.FailedPrecondition, codes.PermissionDenied, codes.Unauthenticated:
		return "authority_rejected"
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.Aborted:
		return "rejected"
	default:
		return "error"
	}
}

type rpcKey struct{}

func Operation(ctx context.Context) string {
	operation, _ := ctx.Value(rpcKey{}).(string)
	return operation
}

func (m *Metrics) Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	operation := rpcOperation(info.FullMethod, req)
	end := m.request("grpc_server", operation)
	ctx = context.WithValue(WithMetrics(ctx, m), rpcKey{}, operation)
	response, err := next(ctx, req)
	end(status.Code(err).String(), RPCOutcome(err))
	return response, err
}

func (m *Metrics) Client(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
	end := m.request("grpc_client", rpcOperation(method, req))
	err := invoke(ctx, method, req, reply, cc, options...)
	end(status.Code(err).String(), RPCOutcome(err))
	return err
}
