package api

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"github.com/gin-gonic/gin"
	"regexp"
	"time"
)

// 人工操作员凭证独立于 MCP，环境行锁与调度准入共享线性化点。
func ciAdmission(router *gin.Engine, db *sql.DB, actor, token string) {
	valid := regexp.MustCompile("^[a-zA-Z0-9_-]{1,96}$")
	if len(token) < 32 || !valid.MatchString(actor) {
		return
	}
	router.POST("/v1/ci-admission", func(c *gin.Context) {
		if subtle.ConstantTimeCompare([]byte(c.GetHeader("Authorization")), []byte("Bearer "+token)) != 1 {
			c.Status(401)
			return
		}
		var req struct {
			Job, Environment int64
			Paused           *bool
			Operation        string
		}
		if c.ShouldBindJSON(&req) != nil || req.Paused == nil || !valid.MatchString(req.Operation) {
			c.Status(400)
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
		defer cancel()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			c.Status(503)
			return
		}
		defer tx.Rollback()
		var id int64
		if err = tx.QueryRowContext(ctx, `SELECT id FROM environment_runs WHERE job_id=? AND id=? AND source='CI' FOR UPDATE`, req.Job, req.Environment).Scan(&id); err != nil {
			c.Status(404)
			return
		}
		var old bool
		var owner string
		err = tx.QueryRowContext(ctx, `SELECT actor,paused FROM ci_admission_events WHERE environment_run_id=? AND operation_id=?`, id, req.Operation).Scan(&owner, &old)
		if err == sql.ErrNoRows {
			_, err = tx.ExecContext(ctx, `INSERT INTO ci_admission_events(environment_run_id,actor,operation_id,paused) VALUES (?,?,?,?)`, id, actor, req.Operation, *req.Paused)
		} else if err == nil && (old != *req.Paused || owner != actor) {
			c.Status(409)
			return
		}
		if err != nil || tx.Commit() != nil {
			c.Status(503)
			return
		}
		c.Status(204)
	})
}
