package xmlutil

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

func ParseCoordinate(s string, limit float64) (float64, error) {
	v, err := strconv.ParseFloat(s, 64)
	// ParseFloat also accepts Go hexadecimal literals and digit separators.
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || strings.ContainsAny(s, "xX_") {
		return 0, errors.New("expected a finite decimal coordinate")
	}
	if v < -limit || v > limit {
		return 0, fmt.Errorf("coordinate outside [%g, %g]", -limit, limit)
	}
	return v, nil
}
