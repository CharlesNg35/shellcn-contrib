package restconn

import (
	"fmt"
	"strings"

	"github.com/charlesng35/shellcn-contrib/shared/configval"
	"github.com/charlesng35/shellcn-contrib/shared/dbcred"
	"github.com/charlesng35/shellcn-contrib/shared/searchrest"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// Stored-credential fields of the authentication group.
const (
	BasicCredentialField  = "basic_credential_id"
	BearerCredentialField = "bearer_credential_id"
	APITokenField         = "api_token_credential_id"
)

// AuthModes describes a plugin's "auth" select: none, basic, bearer, and the
// stored basic and bearer credentials, plus a stored API token when APIToken
// is set. Product names the service in error messages.
type AuthModes struct {
	Protocol string
	Product  string
	APIToken bool
}

func authIs(mode string) *plugin.Condition {
	return &plugin.Condition{AllOf: []plugin.Rule{{Field: "auth", Op: plugin.OpEq, Value: mode}}}
}

// AuthGroup is the "Authentication" config group for m.
func AuthGroup(m AuthModes) plugin.Group {
	options := []plugin.Option{
		{Label: "None", Value: "none"},
		{Label: "Basic auth", Value: "basic"},
		{Label: "Bearer token", Value: "bearer"},
		{Label: "Stored basic auth", Value: "stored_basic"},
		{Label: "Stored bearer token", Value: "stored_bearer"},
	}
	if m.APIToken {
		options = append(options, plugin.Option{Label: "Stored API token", Value: "stored_api_token"})
	}
	stored := func(key, label string, kind plugin.CredentialKind, mode string) plugin.Field {
		return plugin.Field{Key: key, Label: label, Type: plugin.FieldCredentialRef, Required: true, Credential: &plugin.CredentialSelector{
			Kind: kind, Protocols: []string{m.Protocol},
		}, VisibleWhen: authIs(mode)}
	}
	fields := []plugin.Field{
		{Key: "auth", Label: "Authentication", Type: plugin.FieldSelect, Required: true, Default: "none", Options: options},
		{Key: "username", Label: "Username", Type: plugin.FieldText, Required: true, VisibleWhen: authIs("basic")},
		{Key: "password", Label: "Password", Type: plugin.FieldPassword, Secret: true, VisibleWhen: authIs("basic")},
		{Key: "bearer_token", Label: "Bearer token", Type: plugin.FieldPassword, Required: true, Secret: true, VisibleWhen: authIs("bearer")},
		stored(BasicCredentialField, "Stored basic auth", plugin.CredentialKindBasicAuth, "stored_basic"),
		stored(BearerCredentialField, "Stored bearer token", plugin.CredentialKindBearerToken, "stored_bearer"),
	}
	if m.APIToken {
		fields = append(fields, stored(APITokenField, "Stored API token", plugin.CredentialKindAPIToken, "stored_api_token"))
	}
	return plugin.Group{Name: "Authentication", Fields: fields}
}

// ParseAuth resolves the Authorization header the AuthGroup settings select.
func ParseAuth(cfg plugin.ConnectConfig, m AuthModes) (searchrest.Auth, error) {
	auth := configval.String(cfg.Config["auth"], "none")
	switch auth {
	case "none":
		return searchrest.Auth{}, nil
	case "basic":
		username := strings.TrimSpace(cfg.String("username"))
		if username == "" {
			return searchrest.Auth{}, fmt.Errorf("%w: username is required for basic authentication", plugin.ErrInvalidInput)
		}
		return searchrest.BasicAuth(username, cfg.String("password")), nil
	case "bearer":
		token := cfg.String("bearer_token")
		if token == "" {
			return searchrest.Auth{}, fmt.Errorf("%w: bearer token is required", plugin.ErrInvalidInput)
		}
		return searchrest.BearerAuth(token), nil
	case "stored_basic":
		username := dbcred.ResolvedIdentity(cfg, BasicCredentialField)
		if username == "" {
			return searchrest.Auth{}, fmt.Errorf("%w: %s basic credentials require a username", plugin.ErrInvalidInput, m.Product)
		}
		return searchrest.BasicAuth(username, dbcred.ResolvedSecret(cfg, BasicCredentialField)), nil
	case "stored_bearer":
		return searchrest.StoredBearerAuth(cfg, BearerCredentialField, m.Product+" bearer credentials require a token")
	case "stored_api_token":
		if m.APIToken {
			return searchrest.StoredBearerAuth(cfg, APITokenField, m.Product+" API token credentials require a token")
		}
	}
	return searchrest.Auth{}, fmt.Errorf("%w: unsupported authentication mode %q", plugin.ErrInvalidInput, auth)
}
