package httpx

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// MaxBodyBytes bounds a request body. Far above anything the services send.
const MaxBodyBytes = 64 << 20

// WriteJSON writes v as a JSON response. <, > and & are not escaped; readers
// compare decoded strings, so the escaped form does not matter either way.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		status = http.StatusInternalServerError
		buf.Reset()
		buf.WriteString(`{"error":{"code":"INTERNAL","message":"internal error"}}` + "\n")
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(buf.Len()))
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
}

// Object is a request body's top-level JSON object, with each field kept as
// raw JSON until a handler asks for it with the type it expects.
type Object map[string]json.RawMessage

// ReadObject reads the request body strictly, so that every implementation of
// the contract accepts exactly the same bodies: UTF-8 with no byte order mark,
// one standard JSON value (no NaN or Infinity, nothing after it), no lone
// surrogate escape anywhere, and an object at the top level. The
// Content-Type header is not checked.
//
// encoding/json on its own would accept invalid UTF-8 and lone surrogates,
// silently replacing them with U+FFFD, which would store different bytes
// from the ones that were sent.
func ReadObject(r *http.Request) (Object, *Error) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil {
		return nil, Invalid("could not read the body")
	}
	if len(raw) > MaxBodyBytes {
		return nil, Invalid("body is larger than %d bytes", MaxBodyBytes)
	}
	if !utf8.Valid(raw) || hasLoneSurrogate(raw) {
		return nil, Invalid("body must be a JSON object in UTF-8")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		if _, wrongType := err.(*json.UnmarshalTypeError); wrongType {
			return nil, Invalid("body must be a JSON object")
		}
		return nil, Invalid("body must be a JSON object in UTF-8")
	}
	if obj == nil { // the body was `null`
		return nil, Invalid("body must be a JSON object")
	}
	return Object(obj), nil
}

// hasLoneSurrogate reports whether a \u escape inside a JSON string names a
// UTF-16 surrogate that is not part of a high-low pair. Syntax errors are
// left for the JSON decoder to report.
func hasLoneSurrogate(b []byte) bool {
	inString := false
	for i := 0; i < len(b); i++ {
		c := b[i]
		if !inString {
			if c == '"' {
				inString = true
			}
			continue
		}
		switch c {
		case '"':
			inString = false
		case '\\':
			if i+1 < len(b) && b[i+1] != 'u' {
				i++ // a one-character escape such as \" or \\
				continue
			}
			r, ok := hex4(b, i+2)
			if !ok {
				continue
			}
			i += 5 // now on the escape's last hex digit
			switch {
			case r >= 0xDC00 && r <= 0xDFFF:
				return true // a low surrogate with no high surrogate before it
			case r >= 0xD800 && r <= 0xDBFF:
				low, ok := rune(0), false
				if i+2 < len(b) && b[i+1] == '\\' && b[i+2] == 'u' {
					low, ok = hex4(b, i+3)
				}
				if !ok || low < 0xDC00 || low > 0xDFFF {
					return true
				}
				i += 6
			}
		}
	}
	return false
}

func hex4(b []byte, at int) (rune, bool) {
	if at+4 > len(b) {
		return 0, false
	}
	v, err := strconv.ParseUint(string(b[at:at+4]), 16, 32)
	if err != nil {
		return 0, false
	}
	return rune(v), true
}

// Has reports whether name is present, even as null.
func (o Object) Has(name string) bool {
	_, ok := o[name]
	return ok
}

// IsNull reports whether name is absent or null.
func (o Object) IsNull(name string) bool {
	raw, ok := o[name]
	return !ok || string(bytes.TrimSpace(raw)) == "null"
}

// String returns name's value if it is a JSON string.
func (o Object) String(name string) (string, bool) {
	raw := bytes.TrimSpace(o[name])
	if len(raw) == 0 || raw[0] != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

// Bool returns name's value if it is true or false.
func (o Object) Bool(name string) (bool, bool) {
	switch string(bytes.TrimSpace(o[name])) {
	case "true":
		return true, true
	case "false":
		return false, true
	}
	return false, false
}

var intLiteral = regexp.MustCompile(`^-?(0|[1-9][0-9]*)$`)

// Int returns name's value if it is a JSON integer literal (no fraction or
// exponent, not a boolean) between low and the largest int64.
func (o Object) Int(name string, low int64) (int64, bool) {
	raw := bytes.TrimSpace(o[name])
	if !intLiteral.Match(raw) {
		return 0, false
	}
	v, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || v < low {
		return 0, false
	}
	return v, true
}

// Query returns the request's query parameters without dropping any. Use it
// instead of r.URL.Query(), which silently leaves out a parameter that is
// malformed or contains a `;`, so a bad if_version would become an
// unconditional delete. Here only `&` separates parameters, and one that does
// not decode is kept as it was sent, for the handler to refuse.
func Query(r *http.Request) url.Values {
	params := url.Values{}
	for _, pair := range strings.Split(r.URL.RawQuery, "&") {
		if pair == "" {
			continue
		}
		name, value, _ := strings.Cut(pair, "=")
		params.Add(unescape(name), unescape(value))
	}
	return params
}

func unescape(s string) string {
	if decoded, err := url.QueryUnescape(s); err == nil {
		return decoded
	}
	return s
}

var digits = regexp.MustCompile(`^[0-9]+$`)

// QueryInt parses a query-string integer: ASCII digits only (leading zeros
// allowed), at most the largest int64.
func QueryInt(raw string) (int64, bool) {
	if !digits.MatchString(raw) {
		return 0, false
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	return v, err == nil
}
