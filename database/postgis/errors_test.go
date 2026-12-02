package postgis

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestSQLDiagnostics(t *testing.T) {
	cause := errors.New("bad\nvalue\r\t\x1b\x00\"")
	const quotedCause = `"bad\nvalue\r\t\x1b\x00\""`
	id := int64(-42)
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&SQLInsertError{SQLError{"INSERT", cause}, "insert into", "osm_\nroads", &id},
			`insert into "osm_\nroads" (osm_id=-42): ` + quotedCause},
		{&SQLInsertError{SQLError{"DELETE", cause}, "delete from", "osm_roads", &id},
			`delete from "osm_roads" (osm_id=-42): ` + quotedCause},
		{(&bulkTableTx{Table: "osm_roads"}).copyError(cause),
			`COPY into "osm_roads": ` + quotedCause},
		{&SQLError{"SELECT\n1", cause}, "SQL Error: " + quotedCause + ` in query "SELECT\n1"`},
	} {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
		if !errors.Is(tc.err, cause) {
			t.Errorf("lost database error in %T", tc.err)
		}
	}
}

func TestQuoteSQLDiagnosticLimit(t *testing.T) {
	head := strings.Repeat("a", 768)
	tail := strings.Repeat("z", 256)
	for _, tc := range []struct{ input, want string }{
		{head + tail, head + tail},
		{head + "x" + tail, head + "..." + tail},
		{head[:767] + "界middle界" + tail[1:], head[:767] + "..." + tail[1:]},
		{strings.Repeat("\x00", 10000) + "\n", strings.Repeat("\x00", 768) + "..." + strings.Repeat("\x00", 255) + "\n"},
	} {
		if got := quoteSQLDiagnostic(tc.input); got != strconv.Quote(tc.want) {
			t.Errorf("quoting %d bytes: got %s", len(tc.input), got)
		}
	}
}

func TestSQLStateSurvivesTruncation(t *testing.T) {
	message := strings.Repeat("9", 2048) + " out of range"
	cause := &pgconn.PgError{Code: "22003", Message: message}
	got := (&SQLError{query: "INSERT", originalError: cause}).Error()
	if !strings.Contains(got, "...") || !strings.HasSuffix(got, ` out of range" (SQLSTATE "22003") in query "INSERT"`) {
		t.Errorf("unexpected diagnostic: %s", got)
	}
}
