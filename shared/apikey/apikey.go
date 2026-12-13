// Package apikey reads and declares the "auth" select of plugins that
// authenticate with a single API key, typed inline or held as a stored API
// token credential.
package apikey

import (
	"fmt"
	"slices"

	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/dbcred"
	"github.com/charlesng35/shellcn-contrib/shared/searchrest"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Authentication modes.
const (
	None   = "none"
	Inline = "api_key"
	Stored = "credential"
)

// Spec describes a plugin's API-key authentication.
type Spec struct {
	// Protocol is the plugin name stored credentials are offered for.
	Protocol string
	// Product names the service in error messages.
	Product string
	// Modes are the offered modes in display order; the first is the default.
	// Without None, a key is required.
	Modes []string
	// Header carries the key, after Prefix.
	Header string
	Prefix string
}

// Key returns the API key the selected mode yields ("" for None).
func (s Spec) Key(cfg plugin.ConnectConfig) (string, error) {
	mode := configval.String(cfg.Config["auth"], s.Modes[0])
	if !slices.Contains(s.Modes, mode) {
		return "", fmt.Errorf("%w: unsupported authentication mode %q", plugin.ErrInvalidInput, mode)
	}
	var key string
	switch mode {
	case Inline:
		key = cfg.String("api_key")
	case Stored:
		if kind := cfg.CredentialKindFor(plugin.CredentialRefField); kind != "" && kind != plugin.CredentialKindAPIToken {
			return "", fmt.Errorf("%w: %s stored credentials must be API tokens", plugin.ErrInvalidInput, s.Product)
		}
		key = dbcred.ResolvedSecret(cfg, plugin.CredentialRefField)
	}
	if key == "" && !slices.Contains(s.Modes, None) {
		return "", fmt.Errorf("%w: %s API key is required", plugin.ErrInvalidInput, s.Product)
	}
	return key, nil
}

// Auth is the header the selected key is sent in; none when there is no key.
func (s Spec) Auth(cfg plugin.ConnectConfig) (searchrest.Auth, error) {
	key, err := s.Key(cfg)
	if err != nil || key == "" {
		return searchrest.Auth{}, err
	}
	return searchrest.Auth{Header: s.Header, Value: s.Prefix + key}, nil
}

var labels = map[string]string{None: "None", Inline: "API key", Stored: "Stored API key"}

// Group declares the Authentication form group.
func (s Spec) Group() plugin.Group {
	options := make([]plugin.Option, 0, len(s.Modes))
	for _, mode := range s.Modes {
		options = append(options, plugin.Option{Label: labels[mode], Value: mode})
	}
	authIs := func(mode string) *plugin.Condition {
		return &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: mode}}}
	}
	return plugin.Group{Name: "Authentication", Fields: []plugin.Field{
		{Key: "auth", Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: s.Modes[0], Options: options},
		{Key: "api_key", Label: "API key", Type: plugin.FieldPassword, Required: !slices.Contains(s.Modes, None), Secret: true, VisibleWhen: authIs(Inline)},
		{Key: plugin.CredentialRefField, Label: "Stored API key", Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{
			Kind: plugin.CredentialKindAPIToken, Protocols: []string{s.Protocol},
		}, VisibleWhen: authIs(Stored)},
	}}
}
