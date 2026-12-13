package cql

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/charlesng35/shellcn-contrib/shared/sqldb"
	"github.com/charlesng35/shellcn/sdk/plugin"
)

const maxReplicationFactor = 20

// TableIdent validates the route's keyspace and table path parameters.
func TableIdent(rc *plugin.RequestContext) (keyspace, table string, err error) {
	keyspace, err = sqldb.SafeIdentifier(rc.Param("keyspace"))
	if err != nil {
		return "", "", err
	}
	table, err = sqldb.SafeIdentifier(rc.Param("table"))
	if err != nil {
		return "", "", err
	}
	return keyspace, table, nil
}

// IsSystemKeyspace reports the server-owned keyspaces (system, system_schema, ...).
func IsSystemKeyspace(name string) bool {
	return strings.HasPrefix(name, "system")
}

// ReplicationMap renders a keyspace replication literal for SimpleStrategy (a
// single factor) or NetworkTopologyStrategy (a JSON object of datacenter
// factors).
func ReplicationMap(class string, replicationFactor int, datacenterReplication any) (string, error) {
	switch class {
	case "SimpleStrategy":
		if replicationFactor <= 0 {
			replicationFactor = 1
		}
		if replicationFactor > maxReplicationFactor {
			return "", fmt.Errorf("%w: replication factor must be at most 20", plugin.ErrInvalidInput)
		}
		return fmt.Sprintf("{'class': 'SimpleStrategy', 'replication_factor': %d}", replicationFactor), nil
	case "NetworkTopologyStrategy":
		raw, err := sqldb.NormalizeJSONValue(datacenterReplication)
		if err != nil {
			return "", err
		}
		var values map[string]any
		if err := json.Unmarshal(raw, &values); err != nil || len(values) == 0 {
			return "", fmt.Errorf("%w: datacenter replication must be a non-empty JSON object", plugin.ErrInvalidInput)
		}
		parts := []string{"'class': 'NetworkTopologyStrategy'"}
		datacenters := make([]string, 0, len(values))
		for dc := range values {
			datacenters = append(datacenters, dc)
		}
		sort.Strings(datacenters)
		for _, dc := range datacenters {
			if !safeReplicationName(dc) {
				return "", fmt.Errorf("%w: unsafe datacenter name", plugin.ErrInvalidInput)
			}
			factor, ok := Int(values[dc])
			if !ok || factor < 1 || factor > maxReplicationFactor {
				return "", fmt.Errorf("%w: datacenter replication factors must be between 1 and 20", plugin.ErrInvalidInput)
			}
			parts = append(parts, fmt.Sprintf("'%s': %d", dc, factor))
		}
		return "{" + strings.Join(parts, ", ") + "}", nil
	default:
		return "", fmt.Errorf("%w: unsupported replication class", plugin.ErrInvalidInput)
	}
}

// ParseColumns turns a JSON array of {name, type} specs into quoted CQL column
// definitions.
func ParseColumns(value any) ([]string, error) {
	raw, err := sqldb.NormalizeJSONValue(value)
	if err != nil {
		return nil, err
	}
	var specs []sqldb.ColumnSpec
	if err := json.Unmarshal(raw, &specs); err != nil || len(specs) == 0 {
		return nil, fmt.Errorf("%w: columns must be a non-empty JSON array", plugin.ErrInvalidInput)
	}
	out := make([]string, 0, len(specs))
	for _, spec := range specs {
		name, err := sqldb.SafeIdentifier(spec.Name)
		if err != nil {
			return nil, err
		}
		if !SafeType(spec.Type) {
			return nil, fmt.Errorf("%w: unsafe column type", plugin.ErrInvalidInput)
		}
		out = append(out, sqldb.QuoteIdent(name)+" "+strings.TrimSpace(spec.Type))
	}
	return out, nil
}

// SafeType accepts CQL type expressions, collections and frozen types
// included, and rejects anything that could end or comment out a statement.
func SafeType(s string) bool {
	return safeExpression(s, "_<>(), .'\"")
}

// SafePrimaryKey accepts a PRIMARY KEY column list such as ((a, b), c).
func SafePrimaryKey(s string) bool {
	return safeExpression(s, "_(), \"")
}

func safeExpression(s, allowed string) bool {
	s = strings.TrimSpace(s)
	if s == "" || strings.Contains(s, ";") || strings.Contains(s, "--") || strings.Contains(s, "/*") || strings.Contains(s, "*/") {
		return false
	}
	return onlyRunes(s, allowed)
}

func safeReplicationName(s string) bool {
	s = strings.TrimSpace(s)
	return s != "" && onlyRunes(s, "_.-")
}

func onlyRunes(s, allowed string) bool {
	for _, r := range s {
		if !isAlphaNumeric(r) && !strings.ContainsRune(allowed, r) {
			return false
		}
	}
	return true
}

func isAlphaNumeric(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
}

// ScopedKeyspace is the keyspace a listing is narrowed to: the p.keyspace
// query parameter or the keyspace path parameter, or "" for all.
func ScopedKeyspace(rc *plugin.RequestContext) (string, error) {
	keyspace := strings.TrimSpace(rc.Query().Get("p.keyspace"))
	if keyspace == "" {
		keyspace = strings.TrimSpace(rc.Param("keyspace"))
	}
	if keyspace == "" {
		return "", nil
	}
	return sqldb.SafeIdentifier(keyspace)
}
