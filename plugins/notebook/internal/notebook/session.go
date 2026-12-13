package notebook

import (
	"context"
	"io"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"

	"github.com/charlesng35/shellcn-contrib/shared/dockersandbox"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const (
	defaultNotebookImage = "quay.io/jupyter/minimal-notebook:python-3.13.5"
	jupyterPort          = "8888/tcp"
	containerHome        = "/home/jovyan"
	containerWorkspace   = "/home/jovyan/work"
	containerJupyter     = "/home/jovyan/.jupyter"
	containerLocal       = "/home/jovyan/.local"
	containerIPython     = "/home/jovyan/.ipython"
	notebookSourcePrefix = "/shellcn-notebook"
	legacySWFile         = "__shellcn_sw.js"
	startupTimeout       = 60 * time.Second
)

var jupyterApp = dockersandbox.App{
	Name:       "JupyterLab",
	Kind:       "notebook",
	Port:       jupyterPort,
	HealthPath: notebookSourcePrefix + "/lab",
	Startup:    startupTimeout,
}

type Options struct {
	ConnectionID string
	UserID       string
	ActorScope   string
	Image        string
}

type Session struct {
	*dockersandbox.Sandbox
}

func (Notebook) Connect(ctx context.Context, cfg plugin.ConnectConfig) (plugin.Session, error) {
	opts, err := parseOptions(cfg)
	if err != nil {
		return nil, err
	}
	sandbox, err := dockersandbox.Launch(ctx, cfg, jupyterApp, func(ctx context.Context, rt *dockersandbox.Runtime) (string, error) {
		if err := prepareVolumes(ctx, rt, opts); err != nil {
			return "", err
		}
		return startJupyter(ctx, rt, opts)
	})
	if err != nil {
		return nil, err
	}
	return &Session{Sandbox: sandbox}, nil
}

func parseOptions(cfg plugin.ConnectConfig) (Options, error) {
	scope, err := dockersandbox.ParseScope(cfg, protocolName)
	if err != nil {
		return Options{}, err
	}
	opts := Options{
		ConnectionID: scope.ConnectionID,
		UserID:       scope.UserID,
		ActorScope:   scope.ActorScope,
		Image:        strings.TrimSpace(cfg.String("image")),
	}
	if opts.Image == "" {
		opts.Image = defaultNotebookImage
	}
	return opts, nil
}

func (o Options) scope() dockersandbox.Scope {
	return dockersandbox.Scope{ConnectionID: o.ConnectionID, UserID: o.UserID, ActorScope: o.ActorScope}
}

func startJupyter(ctx context.Context, rt *dockersandbox.Runtime, opts Options) (string, error) {
	port := network.MustParsePort(jupyterPort)
	return rt.Start(ctx, dockerContainerName(opts), &container.Config{
		Image:        opts.Image,
		User:         "1000:1000",
		Entrypoint:   []string{"jupyter"},
		Cmd:          jupyterArgs(),
		Env:          jupyterEnv(),
		WorkingDir:   containerWorkspace,
		ExposedPorts: network.PortSet{port: struct{}{}},
		Labels:       dockerLabels(opts, map[string]string{"shellcn.notebook_base_url": notebookSourcePrefix + "/"}),
	}, &container.HostConfig{
		AutoRemove:     false,
		CapDrop:        []string{"ALL"},
		PortBindings:   network.PortMap{port: []network.PortBinding{{HostIP: netip.MustParseAddr("127.0.0.1")}}},
		ReadonlyRootfs: true,
		SecurityOpt:    []string{"no-new-privileges:true"},
		Tmpfs:          map[string]string{"/tmp": "rw,nosuid,nodev,noexec,size=256m"},
		Mounts:         notebookMounts(opts),
	})
}

func prepareVolumes(ctx context.Context, rt *dockersandbox.Runtime, opts Options) error {
	if err := rt.PullImage(ctx, opts.Image); err != nil {
		return err
	}
	err := rt.RunJob(ctx, dockersandbox.Job{
		Name:    dockerContainerName(opts) + "-prep",
		Action:  "notebook volume prep",
		Failure: "notebook volume preparation failed",
		Config: &container.Config{
			Image:      opts.Image,
			User:       "0:0",
			Entrypoint: []string{"sh"},
			Cmd:        []string{"-ec", notebookPrepareScript},
			Env:        []string{"HOME=/tmp"},
			WorkingDir: containerHome,
			Labels:     dockerLabels(opts, map[string]string{"shellcn.purpose": "volumes"}),
		},
		Host: &container.HostConfig{
			AutoRemove:     false,
			ReadonlyRootfs: true,
			SecurityOpt:    []string{"no-new-privileges:true"},
			Tmpfs:          map[string]string{"/tmp": "rw,nosuid,nodev,noexec,size=64m"},
			Mounts:         notebookMounts(opts),
		},
	})
	if err != nil {
		return err
	}
	return rt.RunJob(ctx, dockersandbox.Job{
		Name:    dockerContainerName(opts) + "-probe",
		Action:  "notebook permission probe",
		Failure: "notebook volumes are not writable by sandbox user",
		Config: &container.Config{
			Image:      opts.Image,
			User:       "1000:1000",
			Entrypoint: []string{"sh"},
			Cmd:        []string{"-ec", notebookProbeScript},
			Env:        jupyterEnv(),
			WorkingDir: containerWorkspace,
			Labels:     dockerLabels(opts, map[string]string{"shellcn.purpose": "permissions"}),
		},
		Host: &container.HostConfig{
			AutoRemove:     false,
			CapDrop:        []string{"ALL"},
			ReadonlyRootfs: true,
			SecurityOpt:    []string{"no-new-privileges:true"},
			Tmpfs:          map[string]string{"/tmp": "rw,nosuid,nodev,noexec,size=64m"},
			Mounts:         notebookMounts(opts),
		},
	})
}

const notebookPrepareScript = `
set -eu
mkdir -p /home/jovyan/work /home/jovyan/.jupyter /home/jovyan/.local/share/jupyter/runtime /home/jovyan/.ipython
chown -R 1000:1000 /home/jovyan/. /home/jovyan/work/.
chmod -R u+rwX,g+rwX /home/jovyan/. /home/jovyan/work/.
`

const notebookProbeScript = `
set -eu
mkdir -p "$JUPYTER_CONFIG_DIR" "$JUPYTER_DATA_DIR" "$JUPYTER_RUNTIME_DIR" "$IPYTHONDIR" /home/jovyan/work/.shellcn-probe
touch "$JUPYTER_CONFIG_DIR/.shellcn-probe"
touch "$JUPYTER_DATA_DIR/.shellcn-probe"
touch "$JUPYTER_RUNTIME_DIR/.shellcn-probe"
touch "$IPYTHONDIR/.shellcn-probe"
touch /home/jovyan/work/.shellcn-probe/file
rm -f "$JUPYTER_CONFIG_DIR/.shellcn-probe" "$JUPYTER_DATA_DIR/.shellcn-probe" "$JUPYTER_RUNTIME_DIR/.shellcn-probe" "$IPYTHONDIR/.shellcn-probe"
rm -rf /home/jovyan/work/.shellcn-probe
`

func notebookMounts(opts Options) []mount.Mount {
	return []mount.Mount{
		{Type: mount.TypeVolume, Source: dockerVolumeName(opts, "home"), Target: containerHome},
		{Type: mount.TypeVolume, Source: dockerVolumeName(opts, "workspace"), Target: containerWorkspace},
	}
}

func jupyterArgs() []string {
	return []string{
		"lab",
		"--ip=0.0.0.0",
		"--port=8888",
		"--no-browser",
		"--IdentityProvider.token=",
		"--ServerApp.password=",
		"--ServerApp.allow_remote_access=True",
		"--ServerApp.root_dir=" + containerWorkspace,
		"--ServerApp.base_url=" + notebookSourcePrefix + "/",
		"--ServerApp.default_url=/lab",
		"--ServerApp.quit_button=False",
	}
}

func jupyterEnv() []string {
	return []string{
		"HOME=" + containerHome,
		"JUPYTER_CONFIG_DIR=" + containerJupyter,
		"JUPYTER_DATA_DIR=" + containerLocal + "/share/jupyter",
		"JUPYTER_RUNTIME_DIR=" + containerLocal + "/share/jupyter/runtime",
		"IPYTHONDIR=" + containerIPython,
	}
}

func dockerLabels(opts Options, extra map[string]string) map[string]string {
	return dockersandbox.Labels(protocolName, opts.scope(), extra)
}

func dockerContainerName(opts Options) string {
	return dockersandbox.ContainerName(protocolName, opts.scope())
}

func dockerVolumeName(opts Options, suffix string) string {
	return dockersandbox.VolumeName(protocolName, opts.scope(), suffix)
}

func (s *Session) ServeHTTPProxy(w http.ResponseWriter, r *http.Request) {
	serveProxy(w, r, s.BaseURL, s.Transport)
}

func serveProxy(w http.ResponseWriter, r *http.Request, base *url.URL, transport http.RoundTripper) {
	prefix := plugin.RequestProxyPrefix(r)
	path := stripPublicPrefix(r.URL.Path, prefix)
	if path == "/"+legacySWFile {
		serveLegacyWorkerCleanup(w, prefix)
		return
	}
	proxy := &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			req.URL.Scheme = base.Scheme
			req.URL.Host = base.Host
			req.URL.Path = notebookUpstreamPath(path)
			req.URL.RawPath = ""
			req.Host = base.Host
			req.Header.Set("Accept-Encoding", "identity")
			req.Header.Set("X-Forwarded-Host", r.Host)
			req.Header.Set("X-Forwarded-Prefix", prefix)
			req.Header.Set("X-Forwarded-Proto", forwardedProto(r))
			req.Header.Set("X-Forwarded-Uri", r.URL.RequestURI())
			req.Header.Set("Forwarded", forwardedHeader(r))
			rewriteNotebookOrigin(req)
			applyNotebookWebSocketHeaders(req)
		},
		Transport:     notebookProxyTransport(transport),
		FlushInterval: -1,
		ModifyResponse: func(resp *http.Response) error {
			return rewriteNotebookResponse(resp, base, prefix, r.Host)
		},
	}
	proxy.ServeHTTP(w, r)
}

func stripPublicPrefix(path, prefix string) string {
	if prefix != "" {
		switch {
		case path == prefix:
			return "/"
		case strings.HasPrefix(path, prefix+"/"):
			return strings.TrimPrefix(path, prefix)
		}
	}
	if path == "" {
		return "/"
	}
	return path
}

func rewriteNotebookOrigin(req *http.Request) {
	if req.URL == nil || req.URL.Host == "" || req.Header.Get("Origin") == "" {
		return
	}
	scheme := req.URL.Scheme
	if scheme == "" {
		scheme = "http"
	}
	req.Header.Set("Origin", scheme+"://"+req.URL.Host)
}

func serveLegacyWorkerCleanup(w http.ResponseWriter, prefix string) {
	w.Header().Set("Content-Type", "text/javascript")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Service-Worker-Allowed", prefix+"/")
	_, _ = io.WriteString(w, `self.addEventListener("install",function(){self.skipWaiting();});self.addEventListener("activate",function(e){e.waitUntil(self.registration.unregister().then(function(){return self.clients.matchAll();}).then(function(clients){clients.forEach(function(client){client.navigate(client.url);});}));});`)
}

func notebookUpstreamPath(path string) string {
	if path == "" || path == "/" {
		return notebookSourcePrefix + "/"
	}
	if strings.HasPrefix(path, notebookSourcePrefix+"/") || path == notebookSourcePrefix {
		return path
	}
	return notebookSourcePrefix + path
}

func applyNotebookWebSocketHeaders(req *http.Request) {
	if !strings.EqualFold(req.Header.Get("Upgrade"), "websocket") || req.URL == nil || req.URL.Host == "" {
		return
	}
	req.Host = req.URL.Host
	req.Header.Del("Forwarded")
	req.Header["X-Forwarded-For"] = nil
	req.Header.Del("X-Forwarded-Host")
	req.Header.Del("X-Forwarded-Prefix")
	req.Header.Del("X-Forwarded-Proto")
	req.Header.Del("X-Forwarded-Uri")
}

func rewriteNotebookResponse(resp *http.Response, base *url.URL, prefix, publicHost string) error {
	resp.Header.Set("Alt-Svc", "clear")
	resp.Header.Del("Alt-Used")
	if loc := resp.Header.Get("Location"); loc != "" {
		resp.Header.Set("Location", mapNotebookLocation(loc, base, prefix, publicHost))
	}
	rewriteNotebookCookiePaths(resp.Header, prefix)
	resp.Header.Del("Content-Security-Policy")
	resp.Header.Del("Content-Security-Policy-Report-Only")
	resp.Header.Del("X-Frame-Options")

	ct := resp.Header.Get("Content-Type")
	if !shouldRewriteNotebookBody(ct) {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	_ = resp.Body.Close()
	if err != nil {
		return err
	}
	out := string(body)
	if base != nil {
		out = strings.ReplaceAll(out, base.Scheme+"://"+base.Host, prefix)
	}
	out = strings.ReplaceAll(out, notebookSourcePrefix, prefix)
	resp.Body = io.NopCloser(strings.NewReader(out))
	resp.ContentLength = int64(len(out))
	resp.Header.Set("Content-Length", strconv.Itoa(len(out)))
	return nil
}

func shouldRewriteNotebookBody(contentType string) bool {
	contentType = strings.ToLower(contentType)
	return strings.Contains(contentType, "text/html") ||
		strings.Contains(contentType, "text/css") ||
		strings.Contains(contentType, "text/javascript") ||
		strings.Contains(contentType, "application/javascript") ||
		strings.Contains(contentType, "application/json")
}

func mapNotebookLocation(loc string, base *url.URL, prefix, publicHost string) string {
	if loc == "" {
		return loc
	}
	if strings.HasPrefix(loc, notebookSourcePrefix) {
		return prefix + strings.TrimPrefix(loc, notebookSourcePrefix)
	}
	u, err := url.Parse(loc)
	if err != nil {
		return loc
	}
	upstreamHost := ""
	if base != nil {
		upstreamHost = base.Host
	}
	if u.IsAbs() {
		if u.Host != upstreamHost && u.Host != publicHost {
			return loc
		}
		if strings.HasPrefix(u.Path, notebookSourcePrefix) {
			u.Scheme = ""
			u.Host = ""
			u.Path = prefix + strings.TrimPrefix(u.Path, notebookSourcePrefix)
			return u.String()
		}
	}
	if strings.HasPrefix(u.Path, notebookSourcePrefix) {
		u.Path = prefix + strings.TrimPrefix(u.Path, notebookSourcePrefix)
		return u.String()
	}
	return loc
}

func rewriteNotebookCookiePaths(header http.Header, prefix string) {
	cookies := header.Values("Set-Cookie")
	if len(cookies) == 0 {
		return
	}
	header.Del("Set-Cookie")
	for _, cookie := range cookies {
		parts := strings.Split(cookie, ";")
		out := make([]string, 0, len(parts)+1)
		hasPath := false
		for i, part := range parts {
			trimmed := strings.TrimSpace(part)
			if i == 0 {
				out = append(out, trimmed)
				continue
			}
			lower := strings.ToLower(trimmed)
			switch {
			case strings.HasPrefix(lower, "domain="):
				continue
			case strings.HasPrefix(lower, "path="):
				hasPath = true
				out = append(out, "Path="+prefix)
			default:
				out = append(out, trimmed)
			}
		}
		if !hasPath {
			out = append(out, "Path="+prefix)
		}
		header.Add("Set-Cookie", strings.Join(out, "; "))
	}
}

func forwardedProto(r *http.Request) string {
	if proto := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")); proto != "" {
		return proto
	}
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

func forwardedHeader(r *http.Request) string {
	return "proto=" + forwardedProto(r) + `;host="` + strings.ReplaceAll(r.Host, `"`, "") + `"`
}

func notebookProxyTransport(rt http.RoundTripper) http.RoundTripper {
	if rt == nil {
		return http.DefaultTransport
	}
	return rt
}
