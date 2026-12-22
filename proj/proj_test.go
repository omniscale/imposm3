package proj

import (
	"math"
	"testing"
)

func TestWgsToMerc(t *testing.T) {
	x, y := WgsToMerc(0, 0)
	if x != 0 || math.Abs(y) > 1e-8 {
		t.Fatalf("%v %v", x, y)
	}

	x, y = WgsToMerc(8, 53)
	if math.Abs(x-890555.9263461898) > 1e-6 || math.Abs(y-6982997.920389788) > 1e-6 {
		t.Fatalf("%v %v", x, y)
	}
}

func TestWgsToMercPoles(t *testing.T) {
	for _, tt := range []struct{ lat, want float64 }{
		{-90, -89.99},
		{-89.995, -89.99},
		{-89, -89},
		{89, 89},
		{89.995, 89.99},
		{90, 89.99},
	} {
		x, y := WgsToMerc(0, tt.lat)
		if math.IsNaN(y) || math.IsInf(y, 0) {
			t.Errorf("latitude %v projected to %v", tt.lat, y)
			continue
		}
		_, lat := MercToWgs(x, y)
		if math.Abs(lat-tt.want) > 1e-10 {
			t.Errorf("latitude %v round-tripped to %v, want %v", tt.lat, lat, tt.want)
		}
	}
}

func TestMercToWgs(t *testing.T) {
	long, lat := MercToWgs(0, 0)
	if long != 0 || lat != 0 {
		t.Fatalf("%v %v", long, lat)
	}
	long, lat = MercToWgs(890555.9263461898, 6982997.920389788)
	if math.Abs(long-8) > 1e-6 || math.Abs(lat-53) > 1e-6 {
		t.Fatalf("%v %v", long, lat)
	}
}
