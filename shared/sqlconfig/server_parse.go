package sqlconfig

import (
	"fmt"
	"strings"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Server is a parsed connection to one database of a server.
type Server struct {
	Credentials
	Behavior
	Host            string
	Port            int
	Database        string
	ApplicationName string
}

// ParseServer reads the endpoint, the required "database", the credentials
// and the safety settings. The application name tells the server which
// plugin is connecting.
func (a CertAuth) ParseServer(cfg plugin.ConnectConfig, defaultPort int, l Limits) (Server, error) {
	host, port, err := Endpoint(cfg, defaultPort)
	if err != nil {
		return Server{}, err
	}
	database := strings.TrimSpace(cfg.String("database"))
	if database == "" {
		return Server{}, fmt.Errorf("%w: database is required", plugin.ErrInvalidInput)
	}
	creds, err := a.Parse(cfg)
	if err != nil {
		return Server{}, err
	}
	return Server{
		Credentials:     creds,
		Behavior:        ParseBehavior(cfg, l),
		Host:            host,
		Port:            port,
		Database:        database,
		ApplicationName: plugin.DefaultClientName + "-" + a.Protocol,
	}, nil
}
