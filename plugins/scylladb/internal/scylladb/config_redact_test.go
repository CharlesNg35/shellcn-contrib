package scylladb

import (
	"testing"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
)

func TestRedactConfigValueMasksSecretSettings(t *testing.T) {
	patterns := sqldb.DefaultRedactColumnPatterns()
	secret := row{"name": "ldap_bind_passwd", "value": "hunter2"}
	redactConfigValue(secret, patterns)
	if secret["value"] != sqldb.RedactedValue {
		t.Fatalf("secret setting not masked: %#v", secret)
	}
	plain := row{"name": "num_tokens_per_shard", "value": "256"}
	redactConfigValue(plain, []string{`(?i)password`})
	if plain["value"] != "256" {
		t.Fatalf("plain setting masked: %#v", plain)
	}
	empty := row{"name": "auth_password", "value": ""}
	redactConfigValue(empty, patterns)
	if empty["value"] != "" {
		t.Fatalf("unset secret shown as set: %#v", empty)
	}
}
