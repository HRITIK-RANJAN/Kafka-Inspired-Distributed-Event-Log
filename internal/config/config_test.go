package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestFileSetsDefaultsAndDurationsAreStrings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "b.json")
	os.WriteFile(path, []byte(`{"id": 3, "addr": "127.0.0.1:9", "lease": "1.5s", "retentionBytes": 1000, "fsync": true}`), 0o644)
	cfg := DefaultBroker()
	if err := Load(path, &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.ID != 3 || time.Duration(cfg.Lease) != 1500*time.Millisecond || cfg.RetentionBytes != 1000 || !cfg.Fsync {
		t.Fatalf("%+v", cfg)
	}
	if cfg.MinInsync != 2 || cfg.SegmentBytes != 64<<20 { // untouched defaults survive
		t.Fatalf("defaults lost: %+v", cfg)
	}
	b, _ := json.Marshal(cfg)
	var back Broker
	if err := json.Unmarshal(b, &back); err != nil || back.Lease != cfg.Lease {
		t.Fatalf("round trip: %v", err)
	}
}

func TestUnknownKeysAndBadDurationsAreRejected(t *testing.T) {
	dir := t.TempDir()
	write := func(s string) string {
		p := filepath.Join(dir, "x.json")
		os.WriteFile(p, []byte(s), 0o644)
		return p
	}
	cfg := DefaultBroker()
	if err := Load(write(`{"lease_typo": "1s"}`), &cfg); err == nil {
		t.Fatal("unknown key accepted")
	}
	if err := Load(write(`{"lease": 5}`), &cfg); err == nil {
		t.Fatal("numeric duration accepted")
	}
	if err := Load(filepath.Join(dir, "missing.json"), &cfg); err == nil {
		t.Fatal("missing file accepted")
	}
}

func TestPathFromArgs(t *testing.T) {
	for args, want := range map[string]string{"": "", "-id 1 -config a.json": "a.json", "--config=b.json -id 2": "b.json", "-config": ""} {
		var a []string
		for _, f := range splitFields(args) {
			a = append(a, f)
		}
		if got := PathFromArgs(a); got != want {
			t.Errorf("%q: got %q want %q", args, got, want)
		}
	}
}

func splitFields(s string) []string {
	var out []string
	cur := ""
	for _, r := range s {
		if r == ' ' {
			if cur != "" {
				out = append(out, cur)
			}
			cur = ""
			continue
		}
		cur += string(r)
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}
