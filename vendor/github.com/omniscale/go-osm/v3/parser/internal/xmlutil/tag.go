package xmlutil

import (
	"encoding/xml"
	"errors"
)

// LocalAttrs filters the element's attributes in place and returns their local
// names. It keeps unqualified attributes and those in the element's namespace.
func LocalAttrs(start xml.StartElement) []xml.Attr {
	attrs := start.Attr[:0]
	for _, attr := range start.Attr {
		if attr.Name.Space == "xmlns" || (attr.Name.Space == "" && attr.Name.Local == "xmlns") {
			continue
		}
		if attr.Name.Space != "" && attr.Name.Space != start.Name.Space {
			continue
		}
		attr.Name.Space = ""
		attrs = append(attrs, attr)
	}
	return attrs
}

// ParseTag reads the key and value from namespace-filtered attributes.
func ParseTag(attrs []xml.Attr) (key, value string, err error) {
	var hasKey, hasValue bool
	for _, attr := range attrs {
		switch attr.Name.Local {
		case "k":
			key, hasKey = attr.Value, true
		case "v":
			value, hasValue = attr.Value, true
		}
	}
	if !hasKey {
		return "", "", errors.New(`<tag> missing required attribute "k"`)
	}
	if !hasValue {
		return "", "", errors.New(`<tag> missing required attribute "v"`)
	}
	return key, value, nil
}
