package geom

import (
	"bytes"
	"encoding/binary"

	osm "github.com/omniscale/go-osm/v3"
)

const (
	wkbSridFlag       = 0x20000000
	wkbLineStringType = 2
	wkbPolygonType    = 3
)

func CoordsAsEWKBLineString(coords []osm.Coord, srid int) ([]byte, error) {
	coords = unduplicateCoords(coords)
	if len(coords) < 2 {
		return nil, ErrorOneNodeWay
	}
	buf := &bytes.Buffer{}
	binary.Write(buf, binary.LittleEndian, uint8(1)) // little endian
	if srid != 0 {
		binary.Write(buf, binary.LittleEndian, uint32(wkbLineStringType|wkbSridFlag))
		binary.Write(buf, binary.LittleEndian, uint32(srid))
	} else {
		binary.Write(buf, binary.LittleEndian, uint32(wkbLineStringType))
	}
	binary.Write(buf, binary.LittleEndian, uint32(len(coords)))

	for _, nd := range coords {
		binary.Write(buf, binary.LittleEndian, nd.X)
		binary.Write(buf, binary.LittleEndian, nd.Y)
	}

	return buf.Bytes(), nil
}

func CoordsAsEWKBPolygon(coords []osm.Coord, srid int) ([]byte, error) {
	// TODO undup coords and check if closed
	buf := &bytes.Buffer{}
	binary.Write(buf, binary.LittleEndian, uint8(1)) // little endian
	if srid != 0 {
		binary.Write(buf, binary.LittleEndian, uint32(wkbPolygonType|wkbSridFlag))
		binary.Write(buf, binary.LittleEndian, uint32(srid))
	} else {
		binary.Write(buf, binary.LittleEndian, uint32(wkbPolygonType))
	}
	binary.Write(buf, binary.LittleEndian, uint32(1)) // one ring
	binary.Write(buf, binary.LittleEndian, uint32(len(coords)))

	for _, nd := range coords {
		binary.Write(buf, binary.LittleEndian, nd.X)
		binary.Write(buf, binary.LittleEndian, nd.Y)
	}

	return buf.Bytes(), nil
}
