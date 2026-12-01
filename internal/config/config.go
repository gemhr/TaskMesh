package config

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"time"
)

type Config struct {
	Service           string
	Env               string
	Addr              string
	LogLevel          slog.Level
	LogFormat         string
	ShutdownTimeout   time.Duration
	ReadHeaderTimeout time.Duration
}

func Load(service string) (Config, error) {
	cfg := Config{
		Service:   service,
		Env:       value("TASKMESH_ENV", "development"),
		LogFormat: value("TASKMESH_LOG_FORMAT", "json"),
	}
	if cfg.LogFormat != "json" && cfg.LogFormat != "text" {
		return Config{}, fmt.Errorf("TASKMESH_LOG_FORMAT must be json or text")
	}
	if err := cfg.LogLevel.UnmarshalText([]byte(value("TASKMESH_LOG_LEVEL", "INFO"))); err != nil {
		return Config{}, fmt.Errorf("TASKMESH_LOG_LEVEL: %w", err)
	}
	var err error
	cfg.ShutdownTimeout, err = duration("TASKMESH_SHUTDOWN_TIMEOUT", "5s")
	if err != nil {
		return Config{}, err
	}
	if service == "taskmesh-api" {
		cfg.Addr = value("TASKMESH_HTTP_ADDR", "127.0.0.1:8080")
		_, port, err := net.SplitHostPort(cfg.Addr)
		number, portErr := strconv.ParseUint(port, 10, 16)
		if err != nil || portErr != nil || number == 0 {
			return Config{}, fmt.Errorf("TASKMESH_HTTP_ADDR must be a host:port with a numeric port from 1 to 65535")
		}
		cfg.ReadHeaderTimeout, err = duration("TASKMESH_HTTP_READ_HEADER_TIMEOUT", "5s")
		if err != nil {
			return Config{}, err
		}
	}
	return cfg, nil
}

func value(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return fallback
}

func duration(key, fallback string) (time.Duration, error) {
	d, err := time.ParseDuration(value(key, fallback))
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", key)
	}
	return d, nil
}
