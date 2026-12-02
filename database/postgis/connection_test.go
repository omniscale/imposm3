package postgis

import (
	"os"
	"path/filepath"
	"testing"
)

func TestConnectionConfig(t *testing.T) {
	t.Setenv("PGHOST", "envhost")
	t.Setenv("PGSSLMODE", "")
	t.Setenv("PGAPPNAME", "envapp")
	t.Setenv("PGSERVICE", "")
	for _, tc := range []struct {
		dsn, host, prefix, app string
		tls                    bool
	}{
		{"postgis://", "envhost", "osm_", "envapp", true},
		{"postgres: host='/tmp/pgsocket' prefix=NONE application_name='OSM writer'", "/tmp/pgsocket", "", "OSM writer", false},
		{"postgis:///imposm_bench?host=%2Fvar%2Frun%2Fpostgresql&user=osm&prefix=custom", "/var/run/postgresql", "custom_", "envapp", false},
		{"postgis://osm@db/bench?sslmode=require&prefix=p_&application_name=OSM+writer%20test", "db", "p_", "OSM+writer test", true},
		{"postgres://db/bench?sslmode=disable", "db", "osm_", "envapp", false},
	} {
		cfg, prefix, err := parseConnectionConfig(tc.dsn)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Host != tc.host || prefix != tc.prefix || cfg.RuntimeParams["application_name"] != tc.app || (cfg.TLSConfig != nil) != tc.tls {
			t.Errorf("%s: host=%q prefix=%q application_name=%q TLS=%t", tc.dsn, cfg.Host, prefix, cfg.RuntimeParams["application_name"], cfg.TLSConfig != nil)
		}
		if _, ok := cfg.RuntimeParams["prefix"]; ok {
			t.Errorf("%s would send prefix to PostgreSQL", tc.dsn)
		}
		if cfg.RuntimeParams["client_encoding"] != "UTF8" {
			t.Errorf("%s: client_encoding=%q", tc.dsn, cfg.RuntimeParams["client_encoding"])
		}
	}
	if _, _, err := parseConnectionConfig("postgis: port=invalid"); err == nil {
		t.Fatal("expected invalid connection configuration to fail")
	}
}

func TestConnectionConfigService(t *testing.T) {
	serviceFile := filepath.Join(t.TempDir(), "pg_service.conf")
	if err := os.WriteFile(serviceFile, []byte("[maps]\nhost=maps.example\nsslmode=verify-full\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PGSERVICEFILE", serviceFile)
	t.Setenv("PGHOST", "")
	t.Setenv("PGSSLMODE", "")
	for _, dsn := range []string{"postgis: service=maps", "postgis:///?service=maps"} {
		cfg, _, err := parseConnectionConfig(dsn)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Host != "maps.example" || cfg.TLSConfig == nil || cfg.TLSConfig.InsecureSkipVerify || cfg.TLSConfig.ServerName != cfg.Host {
			t.Errorf("%s: expected service host maps.example with verify-full", dsn)
		}
	}
}
