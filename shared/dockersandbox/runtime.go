// Package dockersandbox runs a plugin's per-user app container on the Docker
// daemon an agent forwards, and reaches it over the agent transport.
package dockersandbox

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	dockerclient "github.com/moby/moby/client"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// AgentSocket is where the agent exposes the host's Docker socket.
const AgentSocket = "/var/docker/docker.sock"

// Runtime is a Docker client dialed through the agent, plus the dialer that
// reaches ports the sandbox publishes on the agent host.
type Runtime struct {
	cli       *dockerclient.Client
	dialApp   func(context.Context, string, string) (net.Conn, error)
	closeOnce sync.Once
}

func New(cfg plugin.ConnectConfig) (*Runtime, error) {
	if cfg.Net == nil {
		return nil, fmt.Errorf("%w: agent transport is unavailable", plugin.ErrUnavailable)
	}
	cli, err := dockerclient.New(
		dockerclient.WithHost("http://docker"),
		dockerclient.WithDialContext(func(ctx context.Context, _, _ string) (net.Conn, error) {
			return cfg.Net.DialContext(ctx, "unix", AgentSocket)
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("%w: create docker client: %v", plugin.ErrUnavailable, err)
	}
	return &Runtime{cli: cli, dialApp: cfg.Net.DialContext}, nil
}

// Transport reaches the sandbox's published ports over the agent.
func (rt *Runtime) Transport() *http.Transport {
	return &http.Transport{DialContext: rt.dialApp}
}

func (rt *Runtime) HealthCheck(ctx context.Context) error {
	if _, err := rt.cli.Ping(ctx, dockerclient.PingOptions{}); err != nil {
		return fmt.Errorf("%w: docker daemon unavailable: %v", plugin.ErrUnavailable, err)
	}
	return nil
}

func (rt *Runtime) PullImage(ctx context.Context, image string) error {
	pull, err := rt.cli.ImagePull(ctx, image, dockerclient.ImagePullOptions{})
	if err != nil {
		return dockerErr("pull docker sandbox image", err)
	}
	defer func() { _ = pull.Close() }()
	if err := pull.Wait(ctx); err != nil {
		return dockerErr("pull docker sandbox image", err)
	}
	return nil
}

// Start replaces any container called name with a new one and starts it.
func (rt *Runtime) Start(ctx context.Context, name string, cfg *container.Config, host *container.HostConfig) (string, error) {
	_ = rt.Remove(ctx, name)
	created, err := rt.cli.ContainerCreate(ctx, dockerclient.ContainerCreateOptions{Name: name, Config: cfg, HostConfig: host})
	if err != nil {
		return "", dockerErr("create docker sandbox", err)
	}
	if _, err := rt.cli.ContainerStart(ctx, created.ID, dockerclient.ContainerStartOptions{}); err != nil {
		_ = rt.Remove(context.Background(), created.ID)
		return "", dockerErr("start docker sandbox", err)
	}
	return created.ID, nil
}

// Job is a one-shot container that must exit 0, such as a volume preparation.
type Job struct {
	Name    string
	Action  string
	Failure string
	Config  *container.Config
	Host    *container.HostConfig
}

// RunJob runs job to completion and always removes its container. A non-zero
// exit reports job.Failure with the container's log tail.
func (rt *Runtime) RunJob(ctx context.Context, job Job) error {
	_ = rt.Remove(ctx, job.Name)
	created, err := rt.cli.ContainerCreate(ctx, dockerclient.ContainerCreateOptions{Name: job.Name, Config: job.Config, HostConfig: job.Host})
	if err != nil {
		return dockerErr("create "+job.Action, err)
	}
	defer func() { _ = rt.Remove(context.Background(), created.ID) }()
	if _, err := rt.cli.ContainerStart(ctx, created.ID, dockerclient.ContainerStartOptions{}); err != nil {
		return dockerErr("start "+job.Action, err)
	}
	wait := rt.cli.ContainerWait(ctx, created.ID, dockerclient.ContainerWaitOptions{Condition: container.WaitConditionNotRunning})
	select {
	case err := <-wait.Error:
		return dockerErr("wait "+job.Action, err)
	case result := <-wait.Result:
		if result.StatusCode != 0 {
			return fmt.Errorf("%w: %s: %s", plugin.ErrUnavailable, job.Failure, rt.Logs(ctx, created.ID))
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// PublishedAddress is the agent-host address Docker bound port to; kind names
// the app in the error when the port is missing.
func (rt *Runtime) PublishedAddress(ctx context.Context, containerID, port, kind string) (string, error) {
	inspect, err := rt.cli.ContainerInspect(ctx, containerID, dockerclient.ContainerInspectOptions{})
	if err != nil {
		return "", dockerErr("inspect docker sandbox", err)
	}
	if inspect.Container.NetworkSettings == nil {
		return "", fmt.Errorf("%w: docker sandbox has no network settings", plugin.ErrUnavailable)
	}
	bindings := inspect.Container.NetworkSettings.Ports[network.MustParsePort(port)]
	if len(bindings) == 0 || bindings[0].HostPort == "" {
		return "", fmt.Errorf("%w: docker sandbox has no published %s port", plugin.ErrUnavailable, kind)
	}
	host := bindings[0].HostIP
	if !host.IsValid() || host.IsUnspecified() {
		host = netip.MustParseAddr("127.0.0.1")
	}
	return net.JoinHostPort(host.String(), bindings[0].HostPort), nil
}

func (rt *Runtime) Running(ctx context.Context, containerID string) bool {
	inspect, err := rt.cli.ContainerInspect(ctx, containerID, dockerclient.ContainerInspectOptions{})
	return err == nil && inspect.Container.State != nil && inspect.Container.State.Running
}

// Logs returns the container's recent output, or the error that hid it.
func (rt *Runtime) Logs(ctx context.Context, containerID string) string {
	logs, err := rt.cli.ContainerLogs(ctx, containerID, dockerclient.ContainerLogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Tail:       "80",
	})
	if err != nil {
		return strings.TrimSpace(err.Error())
	}
	defer func() { _ = logs.Close() }()
	body, err := io.ReadAll(io.LimitReader(logs, 64<<10))
	if err != nil {
		return strings.TrimSpace(err.Error())
	}
	return strings.TrimSpace(string(body))
}

// Remove force-removes a container by id or name; a missing one is not an error.
func (rt *Runtime) Remove(ctx context.Context, containerID string) error {
	if strings.TrimSpace(containerID) == "" {
		return nil
	}
	_, err := rt.cli.ContainerRemove(ctx, containerID, dockerclient.ContainerRemoveOptions{Force: true})
	if err != nil && !cerrdefs.IsNotFound(err) {
		return dockerErr("remove docker sandbox", err)
	}
	return nil
}

func (rt *Runtime) Close() error {
	if rt == nil || rt.cli == nil {
		return nil
	}
	var err error
	rt.closeOnce.Do(func() {
		err = rt.cli.Close()
	})
	return err
}

func dockerErr(action string, err error) error {
	if err == nil {
		return nil
	}
	switch {
	case cerrdefs.IsNotFound(err):
		return fmt.Errorf("%w: %s: %v", plugin.ErrNotFound, action, err)
	case cerrdefs.IsInvalidArgument(err):
		return fmt.Errorf("%w: %s: %v", plugin.ErrInvalidInput, action, err)
	case cerrdefs.IsConflict(err):
		return fmt.Errorf("%w: %s: %v", plugin.ErrConflict, action, err)
	case cerrdefs.IsUnavailable(err):
		return fmt.Errorf("%w: %s: %v", plugin.ErrUnavailable, action, err)
	default:
		return fmt.Errorf("%s: %w", action, err)
	}
}
