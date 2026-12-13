package plugintest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

func TestThresholdProblems(t *testing.T) {
	cases := []struct {
		name  string
		usage plugin.UsageSpec
		want  int
	}{
		{"zero pair", plugin.UsageSpec{PercentKey: "loaded_pct", WarnAt: plugin.Threshold(0), CriticalAt: plugin.Threshold(0)}, 2},
		{"negative warn", plugin.UsageSpec{PercentKey: "x", WarnAt: plugin.Threshold(-1), CriticalAt: plugin.Threshold(90)}, 1},
		{"sane", plugin.UsageSpec{PercentKey: "x", WarnAt: plugin.Threshold(80), CriticalAt: plugin.Threshold(95)}, 0},
		{"lower is worse", plugin.UsageSpec{PercentKey: "x", WarnAt: plugin.Threshold(0), CriticalAt: plugin.Threshold(0), LowerIsWorse: true}, 0},
		{"unset", plugin.UsageSpec{PercentKey: "x"}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			usage := tc.usage
			panel := plugin.Panel{Key: "metrics", Type: plugin.PanelMetrics, Config: plugin.MetricsConfig{Usage: []plugin.MetricUsage{{Key: "loaded_pct", Label: "Load progress", Usage: &usage}}}}
			m := plugin.Manifest{Name: "x", Tabs: []plugin.Panel{panel}}
			data, err := json.Marshal(plugin.BuildProjection(m, nil))
			if err != nil {
				t.Fatal(err)
			}
			got, err := ThresholdProblems(data)
			if err != nil || len(got) != tc.want {
				t.Fatalf("problems = %v, %v; want %d", got, err, tc.want)
			}
		})
	}
}

var releaseVersion = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+$`)

// TestManifestDumps checks the manifest projections scripts/manifest-check.sh dumped
// into MANIFEST_DIR; it is skipped when run without them.
func TestManifestDumps(t *testing.T) {
	dir := os.Getenv("MANIFEST_DIR")
	if dir == "" {
		t.Skip("MANIFEST_DIR is not set")
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no manifests in %s: %v", dir, err)
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var m plugin.Projection
		if err := json.Unmarshal(data, &m); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if !releaseVersion.MatchString(m.Version) {
			t.Errorf("%s: version %q is not a release version", m.Name, m.Version)
		}
		problems, err := ThresholdProblems(data)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range problems {
			t.Errorf("%s: threshold that flags every value: %s", m.Name, p)
		}
	}
}
