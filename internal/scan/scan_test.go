package scan

import (
	"net/http/httptest"
	"testing"
)

const key = "request:11111111-1111-4111-8111-111111111111"

func TestParse(t *testing.T) {
	good := map[string]Query{
		"prefix=request:":                             {Prefix: "request:"},
		"prefix=resource:&type=water&status=BUSY":     {Prefix: "resource:", Type: "water", Status: "BUSY"},
		"prefix=request:&limit=5000&after=" + key:     {Prefix: "request:", Limit: 5000, After: key},
		"prefix=request:&status=COMPLETED&newest=500": {Prefix: "request:", Status: "COMPLETED", Newest: 500},
		"prefix=request:&status=a%26b%3Dc":            {Prefix: "request:", Status: "a&b=c"},
	}
	for raw, want := range good {
		got, err := Parse(httptest.NewRequest("GET", "/data?"+raw, nil))
		if err != nil || got != want {
			t.Errorf("Parse(%s) = %+v, %v; want %+v", raw, got, err, want)
		}
		again, err := Parse(httptest.NewRequest("GET", "/data?"+got.Values().Encode(), nil))
		if err != nil || again != want {
			t.Errorf("%+v became %+v, %v after Values", want, again, err)
		}
	}
	for _, raw := range []string{
		"", "prefix=", "prefix=order:",
		"prefix=request:&type=", "prefix=request:&status=",
		"prefix=request:&limit=", "prefix=request:&limit=0", "prefix=request:&limit=5001", "prefix=request:&limit=-1",
		"prefix=request:&limit=1.5", "prefix=request:&limit=99999999999999999999",
		"prefix=request:&after=", "prefix=request:&after=request:x", "prefix=resource:&after=" + key,
		"prefix=request:&newest=5", "prefix=request:&status=X&newest=0", "prefix=request:&status=X&newest=5001",
		"prefix=request:&status=X&newest=5&type=water", "prefix=request:&status=X&newest=5&limit=5",
		"prefix=request:&status=X&newest=5&after=" + key,
	} {
		if q, err := Parse(httptest.NewRequest("GET", "/data?"+raw, nil)); err == nil {
			t.Errorf("Parse(%s) accepted %+v", raw, q)
		}
	}
}
