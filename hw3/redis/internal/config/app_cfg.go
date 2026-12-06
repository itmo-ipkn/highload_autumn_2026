package config

import (
	"fmt"
)

type AppConfig struct {
	RedisAddr  string
	AppPort    string
	RateLimit  int64
	RateWindow int64
}

func LoadAppConfig() (AppConfig, error) {
	cfg := AppConfig{
		RedisAddr:  getEnvStr("REDIS_ADDR", ""),
		AppPort:    getEnvStr("APP_PORT", ""),
		RateLimit:  int64(getEnvInt("RATE_LIMIT", 60)),
		RateWindow: int64(getEnvInt("RATE_WINDOW", 60)),
	}

	if cfg.RedisAddr == "" || cfg.AppPort == "" || cfg.RateLimit < 1 || cfg.RateWindow < 1 {
		return AppConfig{}, fmt.Errorf(
			"Invalid environment variables: redis_addr=%q, app_port=%q, rate_limit=%d, rate_window=%q",
			cfg.RedisAddr, cfg.AppPort, cfg.RateLimit, cfg.RateWindow,
		)
	}

	return cfg, nil
}
