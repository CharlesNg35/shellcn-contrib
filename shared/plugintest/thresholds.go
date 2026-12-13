package plugintest

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// ThresholdProblems lists the warnAt/criticalAt thresholds in a manifest's
// JSON that can never mean anything: a higher-is-worse threshold at or below
// zero marks every healthy value as warning or critical.
func ThresholdProblems(manifestJSON []byte) ([]string, error) {
	var doc any
	if err := json.Unmarshal(manifestJSON, &doc); err != nil {
		return nil, err
	}
	var problems []string
	walkThresholds(doc, "$", &problems)
	sort.Strings(problems)
	return problems, nil
}

func walkThresholds(node any, path string, problems *[]string) {
	switch v := node.(type) {
	case map[string]any:
		if lower, _ := v["lowerIsWorse"].(bool); !lower {
			for _, key := range []string{"warnAt", "criticalAt"} {
				if n, ok := v[key].(float64); ok && n <= 0 {
					*problems = append(*problems, fmt.Sprintf("%s (%s): %s %v", path, label(v), key, n))
				}
			}
		}
		for key, child := range v {
			walkThresholds(child, path+"."+key, problems)
		}
	case []any:
		for i, child := range v {
			walkThresholds(child, fmt.Sprintf("%s[%d]", path, i), problems)
		}
	}
}

func label(field map[string]any) string {
	for _, key := range []string{"label", "key", "percentKey", "usedKey"} {
		if s, ok := field[key].(string); ok && strings.TrimSpace(s) != "" {
			return s
		}
	}
	return "?"
}
