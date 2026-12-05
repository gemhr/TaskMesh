package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gin-gonic/gin"
)

func sharedJobRoute(router *gin.Engine, service *generation.Service, token string) {
	expected := sha256.Sum256([]byte(token))
	slots := make(chan struct{}, 2)
	router.POST("/v1/shared-jobs", func(c *gin.Context) {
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
		keys := c.Request.Header.Values("Idempotency-Key")
		if len(keys) != 1 || len(strings.TrimSpace(keys[0])) == 0 || len(keys[0]) > 128 {
			c.Status(http.StatusBadRequest)
			return
		}
		var input struct {
			Environments []generation.EnvironmentPlan `json:"environments"`
		}
		body := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 128<<10))
		body.DisallowUnknownFields()
		if body.Decode(&input) != nil || !errors.Is(body.Decode(new(any)), io.EOF) || len(input.Environments) == 0 || len(input.Environments) > 64 {
			c.Status(http.StatusBadRequest)
			return
		}
		for i := range input.Environments {
			e := &input.Environments[i]
			if e.Source == "" {
				e.Source = "MANUAL"
			}
			if e.Priority == "NORMAL" {
				e.Priority = ""
			}
			if (e.Source == "MANUAL" && (len(e.Versions) != 1 || len(e.ResourceIDs) == 0)) || e.ResourceType != "controlled-sql" {
				c.Status(http.StatusBadRequest)
				return
			}
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		plan := generation.Plan{Environments: input.Environments}
		if err := generation.Validate(plan); err != nil {
			c.Status(http.StatusBadRequest)
			return
		}
		job, err := submitShared(ctx, service, keys[0], plan)
		switch {
		case err == nil:
			c.JSON(http.StatusAccepted, gin.H{"job_id": job, "generated": true})
		case errors.Is(err, generation.ErrStopped), errors.Is(err, generation.ErrConflict):
			c.Status(http.StatusConflict)
		default:
			c.Header("Retry-After", "1")
			c.Status(http.StatusServiceUnavailable)
		}
	})
}

func submitShared(ctx context.Context, s *generation.Service, key string, plan generation.Plan) (int64, error) {
	job, err := s.Accept(ctx, "shared-job-api", key, plan)
	if err != nil {
		return job, err
	}
	if err = s.Initialize(ctx, job, plan, len(plan.Environments)*len(plan.Environments[0].Versions)); err != nil {
		return job, err
	}
	var claimID [16]byte
	rand.Read(claimID[:])
	claim, err := s.Claim(ctx, job, hex.EncodeToString(claimID[:]), 10*time.Second)
	if err == nil {
		err = s.Generate(ctx, claim)
	}
	if err != nil && !errors.Is(err, generation.ErrNoBatch) && !errors.Is(err, generation.ErrStopped) {
		return job, err
	}
	state, checkErr := s.CheckComplete(ctx, job)
	if checkErr != nil {
		return job, checkErr
	}
	if state == generation.Complete {
		return job, nil
	}
	if errors.Is(err, generation.ErrStopped) {
		return job, err
	}
	return job, generation.ErrNoBatch
}
