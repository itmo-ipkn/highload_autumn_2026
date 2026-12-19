//go:build integration

package integration

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tc "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestRedisLeaderboard(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	const config = "/usr/local/etc/redis/redis.conf"
	c, err := tc.GenericContainer(ctx, tc.GenericContainerRequest{ContainerRequest: tc.ContainerRequest{
		Image: "redis:7.4.2-alpine", Cmd: []string{"redis-server", config},
		Files:      []tc.ContainerFile{{HostFilePath: filepath.Join("..", "deploy", "redis", "redis.conf"), ContainerFilePath: config, FileMode: 0644}},
		WaitingFor: wait.ForExec([]string{"sh", "-c", `test "$(redis-cli --raw ping)" = PONG`}),
	}, Started: true})
	if c != nil {
		t.Cleanup(func() {
			if err := tc.TerminateContainer(c); err != nil {
				t.Errorf("terminate Redis: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	check := func(want string, args ...string) {
		t.Helper()
		code, r, err := c.Exec(ctx, append([]string{"redis-cli", "--raw", "-e"}, args...), exec.Multiplexed())
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		if code != 0 || strings.TrimSpace(string(b)) != want {
			t.Fatalf("%v: exit %d, got %q, want %q", args, code, b, want)
		}
	}
	const key = "hw3:test:leaderboard"
	check("appendonly\nyes", "CONFIG", "GET", "appendonly")
	check("3", "ZADD", key, "5", "5", "200", "200", "11", "11")
	check("211", "ZADD", key, "XX", "INCR", "200", "11")
	check("3", "ZCARD", key)
	check("11\n211\n200\n200\n5\n5", "ZREVRANGE", key, "0", "9", "WITHSCORES")
}
