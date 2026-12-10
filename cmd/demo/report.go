package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Scenario is one experiment: pass/fail checks plus measured metrics.
type Scenario struct {
	Name    string   `json:"name"`
	Title   string   `json:"title"`
	Pass    bool     `json:"pass"`
	Checks  []Check  `json:"checks"`
	Metrics []Metric `json:"metrics"`
	Tables  []Table  `json:"tables,omitempty"`
	Notes   []string `json:"notes,omitempty"`
	Seconds float64  `json:"seconds"`
}

type Check struct {
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail,omitempty"`
}

type Metric struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type Table struct {
	Title  string     `json:"title"`
	Header []string   `json:"header"`
	Rows   [][]string `json:"rows"`
}

func newScenario(name, title string) *Scenario {
	fmt.Printf("\n=== %s: %s\n", name, title)
	return &Scenario{Name: name, Title: title, Pass: true}
}

func (s *Scenario) check(name string, ok bool, detail string, args ...any) {
	d := fmt.Sprintf(detail, args...)
	s.Checks = append(s.Checks, Check{Name: name, Pass: ok, Detail: d})
	if !ok {
		s.Pass = false
	}
	mark := "PASS"
	if !ok {
		mark = "FAIL"
	}
	fmt.Printf("  [%s] %s  %s\n", mark, name, d)
}

func (s *Scenario) metric(name, format string, args ...any) {
	v := fmt.Sprintf(format, args...)
	s.Metrics = append(s.Metrics, Metric{Name: name, Value: v})
	fmt.Printf("  - %s: %s\n", name, v)
}

func (s *Scenario) note(format string, args ...any) {
	s.Notes = append(s.Notes, fmt.Sprintf(format, args...))
}

func (s *Scenario) table(t Table) {
	s.Tables = append(s.Tables, t)
	fmt.Printf("  %s\n    %s\n", t.Title, strings.Join(t.Header, " | "))
	for _, r := range t.Rows {
		fmt.Printf("    %s\n", strings.Join(r, " | "))
	}
}

func errS(err error) string {
	if err == nil {
		return "ok"
	}
	return err.Error()
}

// writeReport saves JSON and Markdown versions of the results.
func writeReport(dir string, scenarios []*Scenario, env map[string]string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	b, _ := json.MarshalIndent(map[string]any{"env": env, "scenarios": scenarios}, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "results.json"), b, 0o644); err != nil {
		return err
	}

	var md strings.Builder
	md.WriteString("# Kafka-Inspired Event Log — Experiment Report\n\n")
	fmt.Fprintf(&md, "Generated %s by `cmd/demo`. ", time.Now().Format("2006-01-02 15:04:05"))
	md.WriteString("Environment: ")
	for i, k := range sortedKeys(env) {
		if i > 0 {
			md.WriteString(", ")
		}
		fmt.Fprintf(&md, "%s=%s", k, env[k])
	}
	md.WriteString("\n\n| Scenario | Result | Checks | Time |\n|---|---|---|---|\n")
	for _, s := range scenarios {
		passed := 0
		for _, c := range s.Checks {
			if c.Pass {
				passed++
			}
		}
		fmt.Fprintf(&md, "| [%s](#%s) | %s | %d/%d | %.1fs |\n", s.Title, s.Name, passFail(s.Pass), passed, len(s.Checks), s.Seconds)
	}
	for _, s := range scenarios {
		fmt.Fprintf(&md, "\n<a id=\"%s\"></a>\n## %s — %s\n\n", s.Name, s.Title, passFail(s.Pass))
		for _, c := range s.Checks {
			mark := "✅"
			if !c.Pass {
				mark = "❌"
			}
			fmt.Fprintf(&md, "- %s %s", mark, c.Name)
			if c.Detail != "" {
				fmt.Fprintf(&md, " — `%s`", c.Detail)
			}
			md.WriteString("\n")
		}
		if len(s.Metrics) > 0 {
			md.WriteString("\n| Metric | Value |\n|---|---|\n")
			for _, m := range s.Metrics {
				fmt.Fprintf(&md, "| %s | %s |\n", m.Name, m.Value)
			}
		}
		for _, t := range s.Tables {
			fmt.Fprintf(&md, "\n**%s**\n\n| %s |\n|%s\n", t.Title, strings.Join(t.Header, " | "), strings.Repeat("---|", len(t.Header)))
			for _, r := range t.Rows {
				fmt.Fprintf(&md, "| %s |\n", strings.Join(r, " | "))
			}
		}
		for _, n := range s.Notes {
			fmt.Fprintf(&md, "\n> %s\n", n)
		}
	}
	return os.WriteFile(filepath.Join(dir, "REPORT.md"), []byte(md.String()), 0o644)
}

func passFail(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

func sortedKeys(m map[string]string) []string {
	return slices.Sorted(maps.Keys(m))
}
