package searchrest

import (
	"encoding/base64"
	"fmt"

	"github.com/charlesng35/shellcn-contrib/shared/dbcred"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

// BasicAuth is an HTTP Basic Authorization header.
func BasicAuth(username, password string) Auth {
	raw := username + ":" + password
	return Auth{Header: "Authorization", Value: "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))}
}

// BearerAuth is a bearer-token Authorization header.
func BearerAuth(token string) Auth {
	return Auth{Header: "Authorization", Value: "Bearer " + token}
}

// StoredBearerAuth resolves the stored token credential field; missing is the
// invalid-input detail reported when it holds no token.
func StoredBearerAuth(cfg plugin.ConnectConfig, field, missing string) (Auth, error) {
	token := dbcred.ResolvedSecret(cfg, field)
	if token == "" {
		return Auth{}, fmt.Errorf("%w: %s", plugin.ErrInvalidInput, missing)
	}
	return BearerAuth(token), nil
}
