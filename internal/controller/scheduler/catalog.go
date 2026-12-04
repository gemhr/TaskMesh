package scheduler

import (
	"context"
	"errors"
	"regexp"
)

var catalogLabel = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,63}$")

// RegisterResource 建立受控资源目录身份。健康状态由独立核验写入。
func (s *Service) RegisterResource(ctx context.Context, key, resourceType, capability, executor string) (int64, error) {
	if len(key) < 1 || len(key) > 128 || !catalogLabel.MatchString(resourceType) || !catalogLabel.MatchString(capability) {
		return 0, errors.New("无效的环境资源目录身份")
	}
	if _, err := s.db.ExecContext(ctx, `INSERT INTO environment_resources(resource_key,resource_type,capability,executor_id)
 VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE id=id`, key, resourceType, capability, executor); err != nil {
		return 0, err
	}
	var id int64
	var same bool
	err := s.db.QueryRowContext(ctx, `SELECT id,resource_type=? AND capability=? AND executor_id=?
 FROM environment_resources WHERE resource_key=?`, resourceType, capability, executor, key).Scan(&id, &same)
	if err == nil && !same {
		return 0, errors.New("资源目录键已绑定不同资源属性")
	}
	return id, err
}

func generationConflict() error { return errors.New("资源目录键已绑定不同资源属性") }

// SetHealth 更新健康观察，独立占用事实及 token 由 T4/T10 管理。
func (s *Service) SetHealth(ctx context.Context, id int64, health string) error {
	if health != "HEALTHY" && health != "UNHEALTHY" && health != "UNKNOWN" {
		return errors.New("无效的环境资源健康状态")
	}
	res, err := s.db.ExecContext(ctx, "UPDATE environment_resources SET health=? WHERE id=?", health, id)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if n != 0 || err != nil {
		return err
	}
	return s.db.QueryRowContext(ctx, "SELECT id FROM environment_resources WHERE id=?", id).Scan(new(int64))
}
