// Package broker contains small helpers shared by message-broker plugins.
package broker

import (
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func SplitAddresses(raw string, defaultPort int) ([]string, error) {
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r' || r == '\t'
	})
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		addr := strings.TrimSpace(part)
		if addr == "" {
			continue
		}
		if defaultPort > 0 && !hasPort(addr) {
			addr = net.JoinHostPort(addr, strconv.Itoa(defaultPort))
		}
		out = append(out, addr)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: at least one server is required", plugin.ErrInvalidInput)
	}
	return out, nil
}

func hasPort(addr string) bool {
	if strings.HasPrefix(addr, "[") {
		_, _, err := net.SplitHostPort(addr)
		return err == nil
	}
	if strings.Count(addr, ":") > 1 {
		return true
	}
	host, port, err := net.SplitHostPort(addr)
	return err == nil && host != "" && port != ""
}
