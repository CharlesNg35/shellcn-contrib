package dockersandbox

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// App describes the web app a sandbox container serves.
type App struct {
	// Name is the app as readiness errors call it, e.g. "JupyterLab".
	Name string
	// Kind is the app as port and health errors call it, e.g. "notebook".
	Kind string
	// Port is the container port Docker publishes, e.g. "8888/tcp".
	Port       string
	HealthPath string
	Startup    time.Duration
}

// Sandbox is a running app container: the plugin session embeds it and adds
// its own web proxy.
type Sandbox struct {
	BaseURL     *url.URL
	Transport   http.RoundTripper
	runtime     *Runtime
	containerID string
	app         App
	once        sync.Once
}

var removeContainer = func(ctx context.Context, rt *Runtime, containerID string) error {
	return rt.Remove(ctx, containerID)
}

// Launch connects to the agent's Docker daemon, runs start to create the app
// container, and returns once the app answers its health check. Every failure
// releases what was created.
func Launch(ctx context.Context, cfg plugin.ConnectConfig, app App, start func(context.Context, *Runtime) (string, error)) (*Sandbox, error) {
	rt, err := New(cfg)
	if err != nil {
		return nil, err
	}
	s, err := launch(ctx, rt, app, start)
	if err != nil {
		_ = rt.Close()
		return nil, err
	}
	return s, nil
}

func launch(ctx context.Context, rt *Runtime, app App, start func(context.Context, *Runtime) (string, error)) (*Sandbox, error) {
	if err := rt.HealthCheck(ctx); err != nil {
		return nil, err
	}
	containerID, err := start(ctx, rt)
	if err != nil {
		return nil, err
	}
	host, err := rt.PublishedAddress(ctx, containerID, app.Port, app.Kind)
	if err != nil {
		_ = rt.Remove(context.Background(), containerID)
		return nil, err
	}
	s := &Sandbox{
		BaseURL:     &url.URL{Scheme: "http", Host: host},
		Transport:   rt.Transport(),
		runtime:     rt,
		containerID: containerID,
		app:         app,
	}
	if err := s.waitReady(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Sandbox) waitReady(ctx context.Context) error {
	deadline := time.Now().Add(s.app.Startup)
	for {
		if err := s.HealthCheck(ctx); err == nil {
			return nil
		}
		if s.exited(ctx) {
			return fmt.Errorf("%w: %s exited: %s", plugin.ErrUnavailable, s.app.Name, s.logs(ctx))
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: %s did not become ready: %s", plugin.ErrUnavailable, s.app.Name, s.logs(ctx))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func (s *Sandbox) exited(ctx context.Context) bool {
	if s.runtime == nil || s.containerID == "" {
		return false
	}
	return !s.runtime.Running(ctx, s.containerID)
}

func (s *Sandbox) logs(ctx context.Context) string {
	if s.runtime == nil || s.containerID == "" {
		return ""
	}
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.runtime.Logs(cctx, s.containerID)
}

func (s *Sandbox) HealthCheck(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.BaseURL.String()+s.app.HealthPath, nil)
	if err != nil {
		return err
	}
	client := http.Client{Transport: s.Transport, Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 500 {
		return fmt.Errorf("%w: %s returned %s", plugin.ErrUnavailable, s.app.Kind, resp.Status)
	}
	return nil
}

func (s *Sandbox) OpenChannel(context.Context, plugin.ChannelRequest) (plugin.Channel, error) {
	return nil, plugin.ErrNotSupported
}

// Close removes the app container and closes the Docker client, once.
func (s *Sandbox) Close() error {
	var err error
	s.once.Do(func() {
		if s.runtime != nil && s.containerID != "" {
			err = removeContainer(context.Background(), s.runtime, s.containerID)
		}
		if s.runtime != nil {
			if closeErr := s.runtime.Close(); err == nil {
				err = closeErr
			}
		}
	})
	return err
}
