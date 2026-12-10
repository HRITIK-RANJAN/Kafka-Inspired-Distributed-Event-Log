// Package config loads the JSON configuration files of the broker and the
// ownership-service node. A file sets defaults; command-line flags override
// them. (JSON, not YAML, because the project uses only the standard library.)
package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

// Duration is a time.Duration that is written as a string ("800ms") in JSON.
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"800ms\": %w", err)
	}
	v, err := time.ParseDuration(s)
	*d = Duration(v)
	return err
}

// Broker is the configuration of one broker process.
type Broker struct {
	ID             int      `json:"id"`
	Addr           string   `json:"addr"`      // address to listen on
	Advertise      string   `json:"advertise"` // address clients and other brokers use (default: addr)
	Meta           []string `json:"meta"`
	Data           string   `json:"data"`
	LogFormat      string   `json:"logFormat"` // json | text
	Fsync          bool     `json:"fsync"`
	FsyncMode      string   `json:"fsyncMode"` // group | inline
	Lease          Duration `json:"lease"`
	LagMax         Duration `json:"lagMax"`
	MinInsync      int      `json:"minInsync"`
	SegmentBytes   int64    `json:"segmentBytes"`
	RetentionBytes int64    `json:"retentionBytes"`
	RetentionTime  Duration `json:"retentionTime"`
	Maintenance    Duration `json:"maintenance"`
	MaxUncommitted int64    `json:"maxUncommitted"`
}

// DefaultBroker returns the built-in defaults.
func DefaultBroker() Broker {
	return Broker{
		ID: 1, Meta: []string{"127.0.0.1:7901", "127.0.0.1:7902", "127.0.0.1:7903"}, LogFormat: "json",
		FsyncMode: "group", Lease: Duration(800 * time.Millisecond), LagMax: Duration(500 * time.Millisecond), MinInsync: 2,
		SegmentBytes: 64 << 20, Maintenance: Duration(time.Second), MaxUncommitted: 500_000,
	}
}

// Meta is the configuration of one ownership-service node.
type Meta struct {
	ID             int               `json:"id"`
	Peers          map[string]string `json:"peers"` // node id -> address, every node
	Data           string            `json:"data"`
	LogFormat      string            `json:"logFormat"`
	Fsync          bool              `json:"fsync"`
	BrokerTimeout  Duration          `json:"brokerTimeout"`
	SessionTimeout Duration          `json:"sessionTimeout"`
}

func DefaultMeta() Meta {
	return Meta{
		ID: 1, LogFormat: "json", Fsync: true,
		Peers:         map[string]string{"1": "127.0.0.1:7901", "2": "127.0.0.1:7902", "3": "127.0.0.1:7903"},
		BrokerTimeout: Duration(1200 * time.Millisecond), SessionTimeout: Duration(1500 * time.Millisecond),
	}
}

// Load reads path into v, rejecting unknown keys so typos are caught.
func Load(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

// PathFromArgs finds -config / --config in args before flag parsing, so the
// file can supply the flags' defaults.
func PathFromArgs(args []string) string {
	for i, a := range args {
		a = strings.TrimLeft(a, "-")
		switch {
		case a == "config" && i+1 < len(args):
			return args[i+1]
		case strings.HasPrefix(a, "config="):
			return strings.TrimPrefix(a, "config=")
		}
	}
	return ""
}
