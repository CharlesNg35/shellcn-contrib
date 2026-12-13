package sqlconfig

import "github.com/charlesng35/shellcn/sdk/plugin"

// ServerGroup is the "Server" settings group: host, port, then fields.
func ServerGroup(hostPlaceholder string, defaultPort int, fields ...plugin.Field) plugin.Group {
	return plugin.Group{Name: "Server", Fields: append([]plugin.Field{
		{Key: "host", Label: "Host", Type: plugin.FieldText, Required: true, Placeholder: hostPlaceholder},
		{Key: "port", Label: "Port", Type: plugin.FieldNumber, Required: true, Default: defaultPort, Validators: []plugin.Validator{{Type: plugin.ValidatorMin, Value: 1}, {Type: plugin.ValidatorMax, Value: 65535}}},
	}, fields...)}
}
