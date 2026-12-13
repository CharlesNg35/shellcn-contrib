package sqlconfig

import "github.com/charlesng35/shellcn/sdk/plugin"

// Schema is the connection settings form: server, authentication, TLS (with
// clientCertHelp describing the optional mTLS certificate) and safety.
func (a CertAuth) Schema(server plugin.Group, clientCertHelp string, safety Safety) plugin.Schema {
	return plugin.Schema{Groups: []plugin.Group{server, a.Group(), a.TLSGroup(clientCertHelp), safety.Group()}}
}
