package telnet

import "github.com/charlesng35/shellcn/sdk/plugin"

func terminalSchema() *plugin.Schema {
	return &plugin.Schema{Groups: []plugin.Group{{Name: "Terminal", Fields: []plugin.Field{
		{Key: "cols", Label: "Columns", Type: plugin.FieldNumber},
		{Key: "rows", Label: "Rows", Type: plugin.FieldNumber},
	}}}}
}

func shell(rc *plugin.RequestContext, client plugin.ClientStream) error {
	ch, err := rc.Session.OpenChannel(rc.Ctx, plugin.ChannelRequest{Kind: plugin.StreamTerminal, Params: terminalParams(rc)})
	if err != nil {
		return err
	}
	defer func() { _ = ch.Close() }()
	return plugin.ServeTerminal(client, ch)
}

func terminalParams(rc *plugin.RequestContext) map[string]string {
	params := map[string]string{}
	for _, key := range []string{"cols", "rows"} {
		if v := rc.Param(key); v != "" {
			params[key] = v
			continue
		}
		if v := rc.Query().Get("p." + key); v != "" {
			params[key] = v
		}
	}
	return params
}
