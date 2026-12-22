package httpx

import (
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
)

func read(body string) (Object, *Error) {
	return ReadObject(httptest.NewRequest("PUT", "/", strings.NewReader(body)))
}

func TestReadObjectRefusesNonStandardBodies(t *testing.T) {
	bad := map[string]string{
		"nan":               `{"value":"{}","x":NaN}`,
		"infinity":          `{"value":"{}","x":Infinity}`,
		"invalid utf-8":     "{\"value\":\"\xff\"}",
		"bom":               "\xef\xbb\xbf{\"value\":\"{}\"}",
		"lone high":         `{"value":"\ud800"}`,
		"lone high at end":  `{"value":"a\ud83c"}`,
		"lone low":          `{"value":"{}","x":"\udc00"}`,
		"high then non-low": `{"value":"\ud800A"}`,
		"surrogate key":     `{"\udfff":1}`,
		"trailing data":     `{"value":"{}"} x`,
		"empty":             ``,
		"array":             `["value"]`,
		"null":              `null`,
	}
	for name, body := range bad {
		if _, err := read(body); err == nil || err.Status != 400 {
			t.Errorf("%s: got %v, want 400", name, err)
		}
	}
}

func TestReadObjectAcceptsValidSurrogatePairsAndEscapes(t *testing.T) {
	obj, err := read(`{"value":"🌊 \\ud800 \"\\\"", "if_version": 3}`)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := obj.String("value")
	if !ok || value != "🌊 \\ud800 \"\\\"" {
		t.Errorf("value = %q", value)
	}
}

func TestIntFields(t *testing.T) {
	obj, err := read(`{"a":3,"b":-0,"c":3.0,"d":3e0,"e":true,"f":"3","g":9223372036854775807,"h":9223372036854775808,"i":null}`)
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{"a": true, "b": true, "c": false, "d": false, "e": false, "f": false, "g": true, "h": false, "i": false, "missing": false} {
		if _, ok := obj.Int(name, 0); ok != want {
			t.Errorf("Int(%q) ok = %v, want %v", name, ok, want)
		}
	}
	if !obj.IsNull("i") || !obj.IsNull("missing") || obj.IsNull("a") {
		t.Error("IsNull is wrong")
	}
}

func TestQueryInt(t *testing.T) {
	for raw, want := range map[string]bool{"0": true, "007": true, "9223372036854775807": true,
		"9223372036854775808": false, "-1": false, "1.0": false, "": false, "1\n": false, "١": false} {
		if _, ok := QueryInt(raw); ok != want {
			t.Errorf("QueryInt(%q) ok = %v, want %v", raw, ok, want)
		}
	}
}

func TestQueryDropsNoParameter(t *testing.T) {
	for raw, want := range map[string]url.Values{
		"":                             {},
		"if_version=3":                 {"if_version": {"3"}},
		"if%5Fversion=%33&type=a+b%3B": {"if_version": {"3"}, "type": {"a b;"}},
		"type=water&type=food&&status": {"type": {"water", "food"}, "status": {""}},
		"if_version=%zz":               {"if_version": {"%zz"}},
		"if_version=1%":                {"if_version": {"1%"}},
		"if_version=1;x=2":             {"if_version": {"1;x=2"}},
		"a=%zz&if_version=3":           {"a": {"%zz"}, "if_version": {"3"}},
		// net/url gives up on the whole string above 10000 parameters.
		"if_version=3" + strings.Repeat("&", 10001): {"if_version": {"3"}},
	} {
		if got := Query(httptest.NewRequest("GET", "/?"+raw, nil)); !reflect.DeepEqual(got, want) {
			t.Errorf("Query(%.40q) = %v, want %v", raw, got, want)
		}
	}
}
