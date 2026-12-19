package main

import (
	"fmt"
	"os"
	"strconv"

	"github.com/ilyakaznacheev/cleanenv"
)

type config struct {
	Seed   int64 `env:"EVENT_SEED" env-default:"42"`
	Target int64
}

func loadConfig() (config, error) {
	var c config
	if err := cleanenv.ReadEnv(&c); err != nil {
		return c, err
	}
	target := os.Getenv("EVENT_TARGET_BYTES")
	if target == "" {
		target = "234881024"
	}
	n, err := strconv.ParseUint(target, 10, 63)
	if err != nil {
		return c, fmt.Errorf("EVENT_TARGET_BYTES: %w", err)
	}
	c.Target = int64(n)
	return c, nil
}
