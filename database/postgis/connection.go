package postgis

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func parseConnectionConfig(params string) (*pgx.ConnConfig, string, error) {
	params = strings.TrimPrefix(strings.TrimPrefix(params, "postgis:"), "postgres:")
	if strings.HasPrefix(params, "//") {
		params = "postgres:" + params
	}
	cfg, err := pgx.ParseConfig(params)
	if err != nil {
		return nil, "", err
	}
	settings := cfg.RuntimeParams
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
