package vscode

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"

	"github.com/charlesng35/shellcn-contrib/shared/dockersandbox"
	"github.com/charlesng35/shellcn/sdk/plugin"
	"github.com/charlesng35/shellcn/sdk/plugin/webproxy"
)

const (
	defaultWorkspacePath  = "/workspace"
	sandboxUser           = "1000:1000"
	sandboxHomeDir        = "/home/coder"
	sandboxWorkspacePath  = "/workspace"
	sandboxUserDataDir    = "/user-data"
	sandboxExtensionsDir  = "/extensions"
	dockerCodeServerImage = "codercom/code-server:4.127.0"
	codeServerEntrypoint  = "/usr/bin/entrypoint.sh"
	dockerCodeServerPort  = "8080/tcp"
	sandboxTmpfsOptions   = "rw,nosuid,nodev,size=1g"
	startupTimeout        = 45 * time.Second
	gitTimeout            = 2 * time.Minute
)

var codeServerApp = dockersandbox.App{
	Name:       "code-server",
	Kind:       "editor",
	Port:       dockerCodeServerPort,
	HealthPath: "/",
	Startup:    startupTimeout,
}

type VSCode struct{}

type Options struct {
	RepositoryURL        string
	RepositoryRef        string
	RepositoryAuthHeader string
	ConnectionID         string
	UserID               string
	ActorScope           string
	WorkspacePath        string
}

type Session struct {
	*dockersandbox.Sandbox
	workspacePath string
}

func (VSCode) Connect(ctx context.Context, cfg plugin.ConnectConfig) (plugin.Session, error) {
	opts, err := parseOptions(cfg)
	if err != nil {
		return nil, err
	}
	sandbox, err := dockersandbox.Launch(ctx, cfg, codeServerApp, func(ctx context.Context, rt *dockersandbox.Runtime) (string, error) {
		if err := prepareVolumesAndRepo(ctx, rt, opts); err != nil {
			return "", err
		}
		return startCodeServer(ctx, rt, opts)
	})
	if err != nil {
		return nil, err
	}
	return &Session{Sandbox: sandbox, workspacePath: opts.WorkspacePath}, nil
}

func parseOptions(cfg plugin.ConnectConfig) (Options, error) {
	scope, err := dockersandbox.ParseScope(cfg, protocolName)
	if err != nil {
		return Options{}, err
	}
	opts := Options{
		RepositoryURL: strings.TrimSpace(cfg.String("repository_url")),
		RepositoryRef: strings.TrimSpace(cfg.String("repository_ref")),
		ConnectionID:  scope.ConnectionID,
		UserID:        scope.UserID,
		ActorScope:    scope.ActorScope,
		WorkspacePath: strings.TrimSpace(cfg.String("workspace_path")),
	}
	if opts.WorkspacePath == "" {
		opts.WorkspacePath = defaultWorkspacePath
	}
	if !strings.HasPrefix(opts.WorkspacePath, "/") {
		return Options{}, fmt.Errorf("%w: workspace path must be absolute", plugin.ErrInvalidInput)
	}
	authMode := strings.TrimSpace(cfg.String("repository_auth"))
	if authMode == "" {
		authMode = "none"
	}
	if opts.RepositoryURL != "" {
		u, err := url.Parse(opts.RepositoryURL)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return Options{}, fmt.Errorf("%w: repository URL must be absolute", plugin.ErrInvalidInput)
		}
		switch authMode {
		case "none":
		case "stored_token":
			cred, err := cfg.RequiredCredentialFor("repository_token", plugin.CredentialKindAPIToken)
			if err != nil {
				return Options{}, err
			}
			token, err := cred.RequiredValue("token")
			if err != nil {
				return Options{}, err
			}
			opts.RepositoryAuthHeader = gitTokenAuthHeader(token)
		case "inline_token":
			token := strings.TrimSpace(cfg.String("repository_token_value"))
			if token == "" {
				return Options{}, fmt.Errorf("%w: repository token is required", plugin.ErrInvalidInput)
			}
			opts.RepositoryAuthHeader = gitTokenAuthHeader(token)
		case "stored_basic":
			cred, err := cfg.RequiredCredentialFor("repository_basic", plugin.CredentialKindBasicAuth)
			if err != nil {
				return Options{}, err
			}
			username, err := cred.RequiredValue("username")
			if err != nil {
				return Options{}, err
			}
			password, err := cred.RequiredValue("password")
			if err != nil {
				return Options{}, err
			}
			opts.RepositoryAuthHeader = gitBasicAuthHeader(username, password)
		case "inline_basic":
			username := strings.TrimSpace(cfg.String("repository_basic_username"))
			password := cfg.String("repository_basic_password")
			if username == "" || password == "" {
				return Options{}, fmt.Errorf("%w: repository username and password are required", plugin.ErrInvalidInput)
			}
			opts.RepositoryAuthHeader = gitBasicAuthHeader(username, password)
		default:
			return Options{}, fmt.Errorf("%w: unsupported repository auth mode %q", plugin.ErrInvalidInput, authMode)
		}
		opts.WorkspacePath = filepath.Join(sandboxWorkspacePath, repoSlug(opts.RepositoryURL))
	} else if authMode != "none" {
		return Options{}, fmt.Errorf("%w: repository auth requires a repository URL", plugin.ErrInvalidInput)
	}
	return opts, nil
}

func (o Options) scope() dockersandbox.Scope {
	return dockersandbox.Scope{ConnectionID: o.ConnectionID, UserID: o.UserID, ActorScope: o.ActorScope}
}

func startCodeServer(ctx context.Context, rt *dockersandbox.Runtime, opts Options) (string, error) {
	if err := rt.PullImage(ctx, dockerCodeServerImage); err != nil {
		return "", err
	}
	port := network.MustParsePort(dockerCodeServerPort)
	return rt.Start(ctx, dockerContainerName(opts), &container.Config{
		Image:        dockerCodeServerImage,
		User:         sandboxUser,
		Entrypoint:   []string{codeServerEntrypoint},
		Cmd:          codeServerArgs(opts.WorkspacePath),
		Env:          codeServerEnv(),
		WorkingDir:   sandboxWorkspacePath,
		ExposedPorts: network.PortSet{port: struct{}{}},
		Labels:       dockerLabels(opts, nil),
	}, &container.HostConfig{
		AutoRemove:     false,
		CapDrop:        []string{"ALL"},
		PortBindings:   network.PortMap{port: []network.PortBinding{{HostIP: netip.MustParseAddr("127.0.0.1")}}},
		ReadonlyRootfs: true,
		SecurityOpt:    []string{"no-new-privileges:true"},
		Tmpfs:          sandboxTmpfs(),
		Mounts:         sandboxMounts(opts),
	})
}

func prepareVolumesAndRepo(ctx context.Context, rt *dockersandbox.Runtime, opts Options) error {
	if err := rt.PullImage(ctx, dockerCodeServerImage); err != nil {
		return err
	}
	gitCtx, cancel := context.WithTimeout(ctx, gitTimeout)
	defer cancel()
	env := []string{
		"REPOSITORY_URL=" + opts.RepositoryURL,
		"REPOSITORY_REF=" + opts.RepositoryRef,
		"REPOSITORY_DEST=" + opts.WorkspacePath,
		"HOME=/tmp",
	}
	if opts.RepositoryAuthHeader != "" {
		env = append(env,
			"GIT_CONFIG_COUNT=1",
			"GIT_CONFIG_KEY_0=http.extraHeader",
			"GIT_CONFIG_VALUE_0="+opts.RepositoryAuthHeader,
		)
	}
	err := rt.RunJob(gitCtx, dockersandbox.Job{
		Name:    dockerContainerName(opts) + "-git",
		Action:  "repository checkout",
		Failure: "workspace preparation failed",
		Config: &container.Config{
			Image:      dockerCodeServerImage,
			User:       "0:0",
			Entrypoint: []string{"sh"},
			Cmd:        []string{"-ec", workspacePrepareScript},
			Env:        env,
			WorkingDir: sandboxWorkspacePath,
			Labels:     dockerLabels(opts, map[string]string{"shellcn.purpose": "repository"}),
		},
		Host: &container.HostConfig{
			AutoRemove:     false,
			ReadonlyRootfs: true,
			SecurityOpt:    []string{"no-new-privileges:true"},
			Tmpfs:          sandboxTmpfs(),
			Mounts:         sandboxMounts(opts),
		},
	})
	if err != nil {
		return err
	}
	return rt.RunJob(gitCtx, dockersandbox.Job{
		Name:    dockerContainerName(opts) + "-probe",
		Action:  "workspace permission probe",
		Failure: "workspace permissions are not writable by sandbox user",
		Config: &container.Config{
			Image:      dockerCodeServerImage,
			User:       sandboxUser,
			Entrypoint: []string{"sh"},
			Cmd:        []string{"-ec", workspaceProbeScript},
			Env:        []string{"HOME=" + sandboxHomeDir},
			WorkingDir: sandboxWorkspacePath,
			Labels:     dockerLabels(opts, map[string]string{"shellcn.purpose": "permissions"}),
		},
		Host: &container.HostConfig{
			AutoRemove:     false,
			CapDrop:        []string{"ALL"},
			ReadonlyRootfs: true,
			SecurityOpt:    []string{"no-new-privileges:true"},
			Tmpfs:          sandboxTmpfs(),
			Mounts:         sandboxMounts(opts),
		},
	})
}

func sandboxMounts(opts Options) []mount.Mount {
	return []mount.Mount{
		{Type: mount.TypeVolume, Source: workspaceVolumeName(opts), Target: sandboxWorkspacePath},
		{Type: mount.TypeVolume, Source: dockerVolumeName(opts, "home"), Target: sandboxHomeDir},
		{Type: mount.TypeVolume, Source: dockerVolumeName(opts, "user-data"), Target: sandboxUserDataDir},
		{Type: mount.TypeVolume, Source: dockerVolumeName(opts, "extensions"), Target: sandboxExtensionsDir},
	}
}

const workspacePrepareScript = `
set -eu
mkdir -p /workspace /home/coder/.config /user-data/User /user-data/Machine /extensions
if [ -n "${REPOSITORY_URL:-}" ]; then
  dest="${REPOSITORY_DEST:-/workspace}"
  mkdir -p "$(dirname "$dest")"
  git config --global --add safe.directory '*'
  if [ -d "$dest/.git" ] &&
    [ "$(git -C "$dest" config --get remote.origin.url || true)" = "$REPOSITORY_URL" ] &&
    git -C "$dest" rev-parse --verify HEAD >/dev/null 2>&1; then
    git -C "$dest" config remote.origin.fetch '+refs/heads/*:refs/remotes/origin/*'
    git -C "$dest" fetch origin --tags --prune
  else
    rm -rf "$dest"
    git clone -- "$REPOSITORY_URL" "$dest"
  fi
  if [ -n "${REPOSITORY_REF:-}" ]; then
    git -C "$dest" checkout "$REPOSITORY_REF"
  elif ! git -C "$dest" rev-parse --verify HEAD >/dev/null 2>&1; then
    default_ref="$(git -C "$dest" symbolic-ref --quiet --short refs/remotes/origin/HEAD || true)"
    if [ -z "$default_ref" ]; then
      default_ref="origin/main"
    fi
    git -C "$dest" checkout -B "${default_ref#origin/}" "$default_ref"
  fi
fi
chown -R 1000:1000 /workspace/. /home/coder/. /user-data/. /extensions/.
chmod -R u+rwX,g+rwX /workspace/. /home/coder/. /user-data/. /extensions/.
`

const workspaceProbeScript = `
set -eu
mkdir -p /user-data/User /extensions /home/coder/.config /workspace/.shellcn-probe
touch /user-data/User/.shellcn-probe
touch /extensions/.shellcn-probe
touch /home/coder/.config/.shellcn-probe
touch /workspace/.shellcn-probe/file
rm -f /user-data/User/.shellcn-probe /extensions/.shellcn-probe /home/coder/.config/.shellcn-probe
rm -rf /workspace/.shellcn-probe
`

func codeServerArgs(workspacePath string) []string {
	if strings.TrimSpace(workspacePath) == "" {
		workspacePath = sandboxWorkspacePath
	}
	return []string{
		"--bind-addr", "0.0.0.0:8080",
		"--auth", "none",
		"--disable-telemetry",
		"--disable-update-check",
		"--user-data-dir", sandboxUserDataDir,
		"--extensions-dir", sandboxExtensionsDir,
		workspacePath,
	}
}

func codeServerEnv() []string {
	return []string{
		"HOME=" + sandboxHomeDir,
		"XDG_CONFIG_HOME=" + sandboxHomeDir + "/.config",
		"XDG_CACHE_HOME=" + sandboxHomeDir + "/.cache",
		"XDG_DATA_HOME=" + sandboxHomeDir + "/.local/share",
	}
}

func sandboxTmpfs() map[string]string {
	return map[string]string{"/tmp": sandboxTmpfsOptions}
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

func workspaceVolumeName(opts Options) string {
	return dockerVolumeName(opts, "workspace")
}

func gitTokenAuthHeader(token string) string {
	return gitBasicAuthHeader("x-access-token", strings.TrimSpace(token))
}

func gitBasicAuthHeader(username, password string) string {
	username = strings.TrimSpace(username)
	if username == "" || password == "" {
		return ""
	}
	raw := username + ":" + password
	return "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
}

func repoSlug(raw string) string {
	u, err := url.Parse(raw)
	name := "workspace"
	if err == nil {
		base := strings.TrimSuffix(filepath.Base(u.Path), ".git")
		if base != "." && base != "/" && base != "" {
			name = base
		}
	}
	sum := sha256.Sum256([]byte(raw))
	return dockersandbox.SafeName(name) + "-" + hex.EncodeToString(sum[:])[:12]
}

func (s *Session) ServeHTTPProxy(w http.ResponseWriter, r *http.Request) {
	prefix := plugin.RequestProxyPrefix(r)
	if r.URL.Path == "/"+webproxy.SWFile {
		webproxy.ServeWorker(w, prefix)
		return
	}
	req := r
	if s.workspacePath != "" && r.URL.Path == "/" && r.URL.RawQuery == "" {
		q := url.Values{}
		q.Set("folder", s.workspacePath)
		location := strings.TrimRight(prefix, "/") + "/?" + q.Encode()
		if prefix == "" {
			location = "/?" + q.Encode()
		}
		http.Redirect(w, r, location, http.StatusFound)
		return
	}
	webproxy.Serve(w, req, webproxy.Options{
		Base:            s.BaseURL,
		Transport:       codeServerTransport{base: s.Transport, publicPrefix: prefix},
		UpstreamPath:    req.URL.Path,
		UpstreamRawPath: req.URL.RawPath,
		PublicPrefix:    prefix,
	})
}

var workbenchConfigMeta = regexp.MustCompile(`(<meta[^>]+id="vscode-workbench-web-configuration"[^>]+data-settings=")([^"]*)(")`)

type codeServerTransport struct {
	base         http.RoundTripper
	publicPrefix string
}

func (t codeServerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	resp, err := base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if !strings.Contains(resp.Header.Get("Content-Type"), "text/html") || t.publicPrefix == "" {
		return resp, nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	out := rewriteCodeServerWorkbenchConfig(string(body))
	resp.Body = io.NopCloser(strings.NewReader(out))
	resp.ContentLength = int64(len(out))
	resp.Header.Set("Content-Length", strconv.Itoa(len(out)))
	return resp, nil
}

func rewriteCodeServerWorkbenchConfig(page string) string {
	return workbenchConfigMeta.ReplaceAllStringFunc(page, func(match string) string {
		g := workbenchConfigMeta.FindStringSubmatch(match)
		if len(g) != 4 {
			return match
		}
		var cfg map[string]any
		if err := json.Unmarshal([]byte(html.UnescapeString(g[2])), &cfg); err != nil {
			return match
		}
		normalizeCodeServerPath(cfg, "webviewEndpoint")
		normalizeCodeServerPath(cfg, "callbackRoute")
		out, err := json.Marshal(cfg)
		if err != nil {
			return match
		}
		return g[1] + html.EscapeString(string(out)) + g[3]
	})
}

func normalizeCodeServerPath(cfg map[string]any, key string) {
	v, ok := cfg[key].(string)
	if !ok {
		return
	}
	cfg[key] = strings.TrimPrefix(strings.TrimSpace(v), "./")
}
