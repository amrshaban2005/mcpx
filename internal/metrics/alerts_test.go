package metrics

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const alertsPath = "../../deploy/prometheus/alerts.yml"

// TestPrometheusAlertMetricsExist guards the bundled alerts against metric
// renames and removals by checking actual sample names from the collector.
// Prometheus supplies up itself, so only mcpx_* names are checked here.
func TestPrometheusAlertMetricsExist(t *testing.T) {
	raw, err := os.ReadFile(alertsPath)
	if err != nil {
		t.Fatalf("read alerts: %v", err)
	}
	var alerts struct {
		Groups []struct {
			Rules []struct {
				Alert string `yaml:"alert"`
				Expr  string `yaml:"expr"`
			} `yaml:"rules"`
		} `yaml:"groups"`
	}
	if err := yaml.Unmarshal(raw, &alerts); err != nil {
		t.Fatalf("alerts file is not valid YAML: %v", err)
	}

	exposed := exposedSeriesNames(t, populatedCollector())
	metricNames := regexp.MustCompile(`\bmcpx_[a-zA-Z0-9_]+\b`)
	ruleCount, referenceCount := 0, 0
	for _, group := range alerts.Groups {
		for _, rule := range group.Rules {
			ruleCount++
			t.Run(rule.Alert, func(t *testing.T) {
				if strings.TrimSpace(rule.Expr) == "" {
					t.Fatal("alert has no PromQL expression")
				}
				for _, name := range metricNames.FindAllString(rule.Expr, -1) {
					referenceCount++
					if !exposed[name] {
						t.Errorf("alert queries metric the collector does not expose: %s", name)
					}
				}
			})
		}
	}
	if ruleCount == 0 {
		t.Fatal("no alert rules found")
	}
	if referenceCount == 0 {
		t.Fatal("no mcpx_* metric references found in alert expressions")
	}
}
