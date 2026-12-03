package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gin-gonic/gin"
)

func stopRoute(router *gin.Engine, service *jobstop.Service, token string) {
	expected := sha256.Sum256([]byte(token))
	slots := make(chan struct{}, 4)
	router.POST("/v1/jobs/:job/cancel", func(c *gin.Context) {
		value, ok := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
		actual := sha256.Sum256([]byte(value))
		if !ok || subtle.ConstantTimeCompare(actual[:], expected[:]) != 1 {
			c.Header("WWW-Authenticate", "Bearer")
			c.Status(http.StatusUnauthorized)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			c.Status(http.StatusTooManyRequests)
			return
		}
		job, err := strconv.ParseInt(c.Param("job"), 10, 64)
		keys := c.Request.Header.Values("Idempotency-Key")
		if err != nil || job < 1 || len(keys) != 1 {
			c.Status(http.StatusBadRequest)
			return
		}
		var request struct {
			Reason string `json:"reason"`
		}
		if c.Request.ContentLength != 0 {
			body := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 4096))
			body.DisallowUnknownFields()
			if err = body.Decode(&request); err != nil && !errors.Is(err, io.EOF) {
				c.Status(http.StatusBadRequest)
				return
			}
			if err == nil && !errors.Is(body.Decode(new(any)), io.EOF) {
				c.Status(http.StatusBadRequest)
				return
			}
		}
		if request.Reason == "" {
			request.Reason = "operator cancellation"
		}
		fact, err := service.Cancel(c.Request.Context(), job, keys[0], request.Reason)
		switch {
		case err == nil:
			c.JSON(http.StatusAccepted, fact)
		case errors.Is(err, jobstop.ErrInvalid):
			c.Status(http.StatusBadRequest)
		case errors.Is(err, sql.ErrNoRows):
			c.Status(http.StatusNotFound)
		case errors.Is(err, jobstop.ErrConflict):
			c.Status(http.StatusConflict)
		default:
			c.Status(http.StatusServiceUnavailable)
		}
	})
}
