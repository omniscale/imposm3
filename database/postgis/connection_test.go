package postgis

import (
	"strings"
	"testing"
)

func TestConnectionConfig(t *testing.T) {
	t.Setenv("PGHOST", "")
	t.Setenv("PGSSLMODE", "")
	t.Setenv("PGAPPNAME", "")
	for _, tc := range []struct {
		dsn, host, prefix, app string
		tls                    bool
	}{
		{"postgis://", "localhost", "osm_", "", false},
		{"postgres: host='/tmp/pgsocket' prefix=NONE fallback_application_name='OSM writer'", "/tmp/pgsocket", "", "OSM writer", false},
		{"postgis:///imposm_bench?host=%2Fvar%2Frun%2Fpostgresql&user=osm&prefix=custom", "/var/run/postgresql", "custom_", "", false},
		{"postgis://osm@db/bench?sslmode=require&prefix=p_&application_name=explicit&fallback_application_name=fallback", "db", "p_", "explicit", true},
		{"postgres://db/bench?ssl=true", "db", "osm_", "", true},
		{"postgres://db/bench?sslmode=disable&ssl=true&application_name=OSM+writer%20%2B%20reader", "db", "osm_", "OSM writer + reader", true},
	} {
		cfg, prefix, err := parseConnectionConfig(tc.dsn)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Host != tc.host || prefix != tc.prefix || cfg.RuntimeParams["application_name"] != tc.app || (cfg.TLSConfig != nil) != tc.tls {
			t.Errorf("%s: host=%q prefix=%q application_name=%q TLS=%t", tc.dsn, cfg.Host, prefix, cfg.RuntimeParams["application_name"], cfg.TLSConfig != nil)
		}
		for _, k := range []string{"prefix", "fallback_application_name"} {
			if _, ok := cfg.RuntimeParams[k]; ok {
				t.Errorf("%s would be sent to PostgreSQL", k)
			}
		}
	}
	t.Setenv("PGHOST", "envhost")
	t.Setenv("PGSSLMODE", "require")
	t.Setenv("PGAPPNAME", "envapp")
	for _, dsn := range []string{"postgis://?fallback_application_name=fallback", "postgres: fallback_application_name=fallback"} {
		cfg, _, err := parseConnectionConfig(dsn)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Host != "envhost" || cfg.TLSConfig == nil || cfg.RuntimeParams["application_name"] != "envapp" {
			t.Errorf("environment settings lost for %s", dsn)
		}
	}
}

func TestUnsupportedConnectionOptions(t *testing.T) {
	for _, opt := range []string{"sslinline", "binary_parameters", "disable_prepared_binary_result"} {
		for _, dsn := range []string{"postgis: password=secret " + opt + "=true", "postgres://osm:secret@db/bench?" + opt + "=true"} {
			_, _, err := parseConnectionConfig(dsn)
			if err == nil || !strings.Contains(err.Error(), opt) || strings.Contains(err.Error(), "secret") {
				t.Errorf("expected a credential-free error naming %s", opt)
			}
		}
	}
	if _, _, err := parseConnectionConfig("postgis: port=invalid"); err == nil {
		t.Fatal("expected invalid connection configuration to fail")
	}
}
