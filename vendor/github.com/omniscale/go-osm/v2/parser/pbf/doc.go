/*
Package pbf provides an efficient parser for OpenStreetMap PBF files.

Files are parsed in parallel and nodes, ways, relations passed back in blocks via channels.
*/
package pbf

// Regenerate with protoc 36.1 and protoc-gen-go from google.golang.org/protobuf v1.36.12.
//go:generate protoc -I../.. --go_out=../.. --go_opt=paths=source_relative,default_api_level=API_OPAQUE parser/pbf/internal/osmpbf/fileformat.proto parser/pbf/internal/osmpbf/osmformat.proto
