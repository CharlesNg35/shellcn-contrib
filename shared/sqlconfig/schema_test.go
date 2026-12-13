package sqlconfig

import "testing"

func TestCertAuthSchema(t *testing.T) {
	a := CertAuth{Protocol: "db"}
	s := a.Schema(ServerGroup("h", 1), "mtls", Safety{})
	names := []string{}
	for _, g := range s.Groups {
		names = append(names, g.Name)
	}
	if len(names) != 4 || names[0] != "Server" || names[1] != "Authentication" || names[2] != "TLS" || names[3] != "Safety" {
		t.Fatalf("unexpected groups: %v", names)
	}
}
