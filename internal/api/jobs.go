package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gin-gonic/gin"
)

func jobRoutes(router *gin.Engine, q *aggregation.Query, token string) {
	expected := sha256.Sum256([]byte(token))
	slots := make(chan struct{}, 2)
	authorize := func(c *gin.Context) {
		value, ok := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
		actual := sha256.Sum256([]byte(value))
		if !ok || subtle.ConstantTimeCompare(actual[:], expected[:]) != 1 {
			c.Header("WWW-Authenticate", "Bearer")
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			c.Next()
		default:
			c.AbortWithStatus(http.StatusTooManyRequests)
		}
	}
	jobs := router.Group("/v1/jobs/:job", authorize)
	operationKey := regexp.MustCompile("^[a-f0-9]{64}$")
	router.GET("/v1/shared-job-operations/:key", authorize, func(c *gin.Context) {
		key := c.Param("key")
		if !operationKey.MatchString(key) {
			c.Status(http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		job, digest, status, err := q.SharedJobOperation(ctx, key)
		if err != nil {
			jobReadError(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"job_id": job, "request_digest": digest, "job_status": status})
	})

	progress := func(c *gin.Context) {
		id, err := strconv.ParseInt(c.Param("job"), 10, 64)
		if err != nil || id < 1 {
			c.Status(http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		p, err := q.Progress(ctx, id)
		if err != nil {
			jobReadError(c, err)
			return
		}
		c.JSON(http.StatusOK, p)
	}
	jobs.GET("/signal", func(c *gin.Context) {
		id, e := strconv.ParseInt(c.Param("job"), 10, 64)
		offset, oe := strconv.Atoi(c.DefaultQuery("offset", "0"))
		if e != nil || oe != nil {
			c.Status(400)
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
		defer cancel()
		page, err := q.SignalCases(ctx, id, offset, os.Getenv("TASKMESH_CI_DEPLOYMENT"))
		if err != nil {
			jobReadError(c, err)
			return
		}
		c.JSON(200, page)
	})
	jobs.GET("", progress)
	jobs.GET("/progress", progress)
	list := func(results bool) gin.HandlerFunc {
		return func(c *gin.Context) {
			id, err := strconv.ParseInt(c.Param("job"), 10, 64)
			after, aerr := strconv.ParseInt(c.DefaultQuery("after", "-1"), 10, 64)
			limit, lerr := strconv.Atoi(c.DefaultQuery("limit", "50"))
			if err != nil || aerr != nil || lerr != nil || id < 1 {
				c.Status(http.StatusBadRequest)
				return
			}
			ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
			defer cancel()
			read := q.Units
			if results {
				read = q.Results
			}
			page, err := read(ctx, id, after, limit)
			if err != nil {
				jobReadError(c, err)
				return
			}
			c.JSON(http.StatusOK, page)
		}
	}
	jobs.GET("/units", list(false))
	jobs.GET("/results", list(true))
	jobs.GET("/units/:unit/attempts", func(c *gin.Context) {
		id, err := strconv.ParseInt(c.Param("job"), 10, 64)
		unit, uerr := strconv.ParseInt(c.Param("unit"), 10, 64)
		after, aerr := strconv.ParseInt(c.DefaultQuery("after", "0"), 10, 64)
		limit, lerr := strconv.Atoi(c.DefaultQuery("limit", "50"))
		if err != nil || uerr != nil || aerr != nil || lerr != nil {
			c.Status(http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		page, err := q.Attempts(ctx, id, unit, after, limit)
		if err != nil {
			jobReadError(c, err)
			return
		}
		c.JSON(http.StatusOK, page)
	})

	jobs.GET("/units/:unit/attempts/:attempt/cases", func(c *gin.Context) {
		job, jerr := strconv.ParseInt(c.Param("job"), 10, 64)
		unit, uerr := strconv.ParseInt(c.Param("unit"), 10, 64)
		attempt, terr := strconv.ParseInt(c.Param("attempt"), 10, 64)
		after, aerr := strconv.ParseInt(c.DefaultQuery("after", "-1"), 10, 64)
		limit, lerr := strconv.Atoi(c.DefaultQuery("limit", "50"))
		if jerr != nil || uerr != nil || terr != nil || aerr != nil || lerr != nil {
			c.Status(http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()
		page, err := q.CaseHistory(ctx, job, unit, attempt, after, limit)
		if err != nil {
			jobReadError(c, err)
			return
		}
		c.JSON(http.StatusOK, page)
	})
}

func jobReadError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, sql.ErrNoRows):
		c.Status(http.StatusNotFound)
	case errors.Is(err, aggregation.ErrPage):
		c.Status(http.StatusBadRequest)
	default:
		c.Status(http.StatusServiceUnavailable)
	}
}
