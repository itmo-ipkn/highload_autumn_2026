package env

import (
	"log"
	"os"
	"strconv"
	"time"
)

func String(name string) string {
	value := os.Getenv(name)
	if value == "" {
		log.Fatalf("%s is not set", name)
	}
	return value
}

func Int(name string) int {
	value, err := strconv.Atoi(String(name))
	if err != nil {
		log.Fatalf("%s: %v", name, err)
	}
	return value
}

func Float(name string) float64 {
	value, err := strconv.ParseFloat(String(name), 64)
	if err != nil {
		log.Fatalf("%s: %v", name, err)
	}
	return value
}

func Millis(name string) time.Duration {
	return time.Duration(Int(name)) * time.Millisecond
}
