package postgis

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func parseConnectionConfig(params string) (*pgx.ConnConfig, string, error) {
	params = strings.TrimPrefix(strings.TrimPrefix(params, "postgis:"), "postgres:")
	defaultHost := os.Getenv("PGHOST") == ""
	defaultSSL := os.Getenv("PGSSLMODE") == ""
	const inlineError = "sslinline is unsupported by pgx; use certificate file paths in sslcert, sslkey and sslrootcert"

	if strings.HasPrefix(params, "//") {
		addr, rawQuery, _ := strings.Cut(params, "?")
		query, err := url.ParseQuery(rawQuery)
		if err != nil {
			return nil, "", errors.New("invalid database connection URL query")
		}
		if query.Has("sslinline") {
			return nil, "", errors.New(inlineError)
		}
		// Leave multi-host and socket addresses in their original URI encoding for pgx.
		authority, _, _ := strings.Cut(addr[2:], "/")
		host := authority[strings.LastIndexByte(authority, '@')+1:]
		if defaultHost && (host == "" || strings.HasPrefix(host, ":") && !strings.Contains(host, ",")) && !query.Has("host") {
			rawQuery = "host=localhost&" + rawQuery
		}
		if defaultSSL {
			rawQuery = "sslmode=disable&" + rawQuery
		}
		// Keep option order and the existing URL convention that + means a space.
		params = "postgres:" + addr + "?" + strings.ReplaceAll(rawQuery, "+", "%20")
	} else {
		// In keyword DSNs later options override the defaults, including quoted values.
		if defaultHost {
			params = "host=localhost " + params
		}
		if defaultSSL {
			params = "sslmode=disable " + params
		}
	}

	cfg, err := pgx.ParseConfig(params)
	if err != nil {
		// TLS setup may try to open an inline private key as a filename.
		if strings.Contains(params, "sslinline") || strings.Contains(params, "-----BEGIN") {
			return nil, "", errors.New(inlineError)
		}
		return nil, "", fmt.Errorf("parsing database connection: %w", err)
	}
	settings := cfg.RuntimeParams
	if _, ok := settings["sslinline"]; ok {
		return nil, "", errors.New(inlineError)
	}
	for _, option := range []string{"binary_parameters", "disable_prepared_binary_result"} {
		if _, ok := settings[option]; ok {
			return nil, "", fmt.Errorf("remove %s from the connection string; pgx selects query wire formats", option)
		}
	}
	if name, ok := settings["fallback_application_name"]; ok {
		if _, set := settings["application_name"]; !set {
			settings["application_name"] = name
		}
		delete(settings, "fallback_application_name")
	}
	settings["client_encoding"] = "UTF8"

	prefix := settings["prefix"]
	delete(settings, "prefix")
	switch {
	case prefix == "NONE":
		prefix = ""
	case prefix == "":
		prefix = "osm_"
	case !strings.HasSuffix(prefix, "_"):
		prefix += "_"
	}
	return cfg, prefix, nil
}

func registerPostGISTypes(ctx context.Context, conn *pgx.Conn) error {
	var geometryOID, hstoreOID uint32
	err := conn.QueryRow(ctx, `SELECT coalesce(to_regtype('geometry')::oid, 0),
		coalesce(to_regtype('hstore')::oid, 0)`).Scan(&geometryOID, &hstoreOID)
	if err != nil {
		return err
	}
	types := conn.TypeMap()
	if geometryOID != 0 {
		// The PostGIS geometry binary format is EWKB.
		types.RegisterType(&pgtype.Type{Name: "geometry", OID: geometryOID, Codec: pgtype.ByteaCodec{}})
	}
	if hstoreOID != 0 {
		types.RegisterType(&pgtype.Type{Name: "hstore", OID: hstoreOID, Codec: pgtype.HstoreCodec{}})
	}
	return nil
}
