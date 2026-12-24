package dockerlib

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
	dockerclient "github.com/docker/docker/client"
	"github.com/stretchr/testify/require"
)

// The real daemon, opt-in: GRAPHENE_DOCKER_IT=1. A container busy on one
// core reads as busy on one core, and its memory leaves out the page
// cache like docker stats.
func TestStatsOfABusyContainerAgainstDaemon(t *testing.T) {
	if os.Getenv("GRAPHENE_DOCKER_IT") == "" {
		t.Skip("set GRAPHENE_DOCKER_IT=1 to run against the local docker daemon")
	}
	img := os.Getenv("GRAPHENE_DOCKER_IT_IMAGE")
	if img == "" {
		img = "busybox"
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cli, err := dockerclient.NewClientWithOpts(dockerclient.FromEnv, dockerclient.WithAPIVersionNegotiation())
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()
	created, err := cli.ContainerCreate(ctx, &container.Config{Image: img, Cmd: []string{"sh", "-c", "while :; do :; done"}},
		&container.HostConfig{AutoRemove: true}, nil, nil, "")
	require.NoError(t, err)
	t.Cleanup(func() {
		grace := 0
		_ = cli.ContainerStop(context.Background(), created.ID, container.StopOptions{Timeout: &grace})
	})
	require.NoError(t, cli.ContainerStart(ctx, created.ID, container.StartOptions{}))
	time.Sleep(2 * time.Second)

	s, ok := readStats(ctx, cli, created.ID)
	require.True(t, ok)
	series := statsSeries(s, time.Now())
	require.Len(t, series, 2, "a running container has a cpu reading")
	require.Equal(t, "docker.container.cpu.percent", series[1].Name)
	require.Greater(t, series[1].Points[0].Value, 50.0, "busy on one core")
	require.LessOrEqual(t, series[0].Points[0].Value, float64(s.MemoryStats.Usage))
}
