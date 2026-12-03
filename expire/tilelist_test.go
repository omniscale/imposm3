package expire

import (
	"bufio"
	"bytes"
	"math"
	"regexp"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
)

func TestTileList_ExpireCoordsAdaptive(t *testing.T) {
	for _, test := range []struct {
		coords        []osm.Coord
		expectedNum   int
		expectedLevel int
		closed        bool
	}{
		// point
		{[]osm.Coord{{X: 8.30, Y: 53.26}}, 1, 14, false},

		// point + paddings
		{[]osm.Coord{{X: 0, Y: 0}}, 4, 14, false},
		{[]osm.Coord{{X: 0.01, Y: 0}}, 2, 14, false},
		{[]osm.Coord{{X: 0, Y: 0.01}}, 2, 14, false},
		{[]osm.Coord{{X: 0.01, Y: 0.01}}, 1, 14, false},

		// line
		{[]osm.Coord{{}, {X: 0.01}}, 1, 14, false},
		{[]osm.Coord{{}, {X: math.NaN(), Y: math.NaN()}, {X: 0.01}}, 0, 0, false},
		{[]osm.Coord{{X: math.NaN(), Y: math.NaN()}}, 0, 0, true},
		{[]osm.Coord{
			{X: 8.30, Y: 53.25},
			{X: 8.30, Y: 53.30},
		}, 5, 14, false},
		// same line, but split into multiple segments
		{[]osm.Coord{
			{X: 8.30, Y: 53.25},
			{X: 8.30, Y: 53.27},
			{X: 8.30, Y: 53.29},
			{X: 8.30, Y: 53.30},
		}, 5, 14, false},

		// L-shape
		{[]osm.Coord{
			{X: 8.30, Y: 53.25},
			{X: 8.30, Y: 53.30},
			{X: 8.35, Y: 53.30},
		}, 8, 14, false},

		//  line (triangle)
		{[]osm.Coord{
			{X: 8.30, Y: 53.25},
			{X: 8.30, Y: 53.30},
			{X: 8.35, Y: 53.30},
			{X: 8.30, Y: 53.25},
		}, 11, 14, false},
		// same line but closed/polygon (triangle), whole bbox (4x5 tiles) is expired
		{[]osm.Coord{
			{X: 8.30, Y: 53.25},
			{X: 8.30, Y: 53.30},
			{X: 8.35, Y: 53.30},
			{X: 8.30, Y: 53.25},
		}, 20, 14, true},

		// large triangle, moved zoom level up
		{[]osm.Coord{
			{X: 8.30, Y: 53.25},
			{X: 8.30, Y: 53.90},
			{X: 8.85, Y: 53.90},
			{X: 8.30, Y: 53.25},
		}, 28, 11, true},
		// same large triangle but as line, moved just one zoom level up to be
		// able to follow the outline more precise
		{[]osm.Coord{
			{X: 8.30, Y: 53.25},
			{X: 8.30, Y: 53.90},
			{X: 8.85, Y: 53.90},
			{X: 8.30, Y: 53.25},
		}, 63, 13, false},
		// long line, accross world
		{[]osm.Coord{
			{X: -170, Y: -80},
			{X: 170, Y: 80},
		}, 17, 4, false},
		// large polygon, accross world
		{[]osm.Coord{
			{X: -160, Y: -70},
			{X: 160, Y: -70},
			{X: 160, Y: 70},
			{X: -160, Y: 70},
		}, 48, 3, true},

		// expire tiles use Webmercator, ignore coords at the poles
		{[]osm.Coord{
			{X: 0, Y: 90},
			{X: 0, Y: 89},
		}, 0, 0, true},
		{[]osm.Coord{
			{X: 0, Y: -90},
			{X: 0, Y: -89},
		}, 0, 0, true},
		{[]osm.Coord{
			{X: -170, Y: 89},
			{X: 170, Y: 70},
		}, 0, 0, true},
	} {
		t.Run("", func(t *testing.T) {
			tl := NewTileList(14, "")
			tl.ExpireCoords(test.coords, test.closed)
			for z := 0; z <= tl.maxZoom; z++ {
				expected := 0
				if z == test.expectedLevel {
					expected = test.expectedNum
				}
				if len(tl.tiles[z]) != expected {
					t.Errorf("expected %d tiles, got %d in z=%d", expected, len(tl.tiles[z]), z)
					for tk := range tl.tiles[z] {
						t.Errorf("\t%v", tk)
					}
				}
			}
			buf := bytes.Buffer{}
			if err := tl.writeTiles(&buf); err != nil {
				t.Errorf("error writing tiles list: %s", err)
			}

			tileRe := regexp.MustCompile(`^\d+/\d+/\d+$`)
			scanner := bufio.NewScanner(&buf)

			lines := 0

			for scanner.Scan() {
				line := scanner.Text()
				lines++

				if !tileRe.MatchString(line) {
					t.Errorf("line %d does is not a tile coordinate: %s", lines, line)
				}
			}

			if err := scanner.Err(); err != nil {
				t.Fatalf("rrror reading buffer: %v", err)
			}

			if lines != test.expectedNum {
				t.Errorf("expected %d lines, but got %d", test.expectedNum, lines)
			}
		})
	}
}
