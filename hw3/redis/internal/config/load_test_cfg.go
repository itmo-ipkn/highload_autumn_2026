package config

import (
	"fmt"
)

type TestConfig struct {
	AppUrl        string
	TotalRequests int
	Concurrency   int
	MaxAllowed    int64
}

func LoadTestConfig() (TestConfig, error) {
	cfg := TestConfig{
		AppUrl:        getEnvStr("APP_URL", ""),
		TotalRequests: getEnvInt("TOTAL_REQUESTS", 10000),
		Concurrency:   getEnvInt("CONCURRENCY", 100),
		MaxAllowed:    int64(getEnvInt("MAX_ALLOWED", 10)),
	}

	if cfg.AppUrl == "" || cfg.TotalRequests < 1 || cfg.Concurrency < 1 || cfg.MaxAllowed < 1 {
		return TestConfig{}, fmt.Errorf(
			"Invalid environment variables: app_url=%q, total_requests=%q, concurrency=%d, max_allowed=%q,",
			cfg.AppUrl,
			cfg.TotalRequests,
			cfg.Concurrency,
			cfg.MaxAllowed,
		)
	}

	return cfg, nil
}
