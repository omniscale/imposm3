package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCacheSnappy(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(configPath, []byte(`{"cache_snappy":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	for name, parse := range map[string]func([]string) Base{
		"import": func(args []string) Base { return ParseImport(args).Base },
		"diff":   func(args []string) Base { opts, _ := ParseDiffImport(args); return opts },
		"run":    ParseRunImport,
	} {
		t.Run(name, func(t *testing.T) {
			for _, tt := range []struct {
				args []string
				want bool
			}{
				{nil, false},
				{[]string{"-cache-snappy"}, true},
				{[]string{"-config", configPath}, true},
				{[]string{"-config", configPath, "-cache-snappy=false"}, false},
			} {
				args := append([]string{"-mapping", "mapping.yml"}, tt.args...)
				if got := parse(args).CacheSnappy; got != tt.want {
					t.Errorf("%v: CacheSnappy = %t, want %t", args, got, tt.want)
				}
			}
		})
	}
}
