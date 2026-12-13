package loki

import (
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func routeByID(id string) plugin.Route {
	for _, r := range Routes() {
		if r.ID == id {
			return r
		}
	}
	return plugin.Route{}
}

func actionByID(id string) plugin.Action {
	for _, a := range actions() {
		if a.ID == id {
			return a
		}
	}
	return plugin.Action{}
}

func TestDeleteRequestRisk(t *testing.T) {
	create := routeByID(rid("delete.create"))
	if create.Risk != plugin.RiskDestructive || !create.Critical {
		t.Errorf("delete.create = %q critical=%v, want critical destructive", create.Risk, create.Critical)
	}
	if cancel := routeByID(rid("delete.cancel")); cancel.Risk != plugin.RiskWrite || cancel.Critical {
		t.Errorf("delete.cancel = %q critical=%v, want write", cancel.Risk, cancel.Critical)
	}
}

func TestDeleteActionsNameTheirTarget(t *testing.T) {
	create := actionByID(rid("delete.create"))
	if create.ConfirmPhrase != "delete logs" || create.Target != "from ${resource.name}" {
		t.Errorf("delete.create phrase=%q target=%q", create.ConfirmPhrase, create.Target)
	}
	if got := actionByID(rid("delete.cancel")).Target; got != "delete request ${record.request_id}" {
		t.Errorf("delete.cancel target = %q", got)
	}
}
