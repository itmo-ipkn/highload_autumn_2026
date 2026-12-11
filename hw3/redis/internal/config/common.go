package config

import (
	"os"
	"strconv"
	"strings"
)

func getEnvStr(key, fallback string) string {
	if v, ok := os.LookupEnv(strings.TrimSpace(key)); ok && v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}
