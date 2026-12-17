package contract

import (
	"testing"
	"time"
)

// The worked examples from the contract (§4.1). The Python suite checks the
// same table through a running coordinator.
func TestShardExamples(t *testing.T) {
	examples := map[string]int{
		"request:11111111-1111-4111-8111-111111111111":  1,
		"request:22222222-2222-4222-8222-222222222222":  0,
		"request:44444444-4444-4444-8444-444444444444":  2,
		"resource:33333333-3333-4333-8333-333333333333": 2,
	}
	for key, want := range examples {
		if got := ShardFor(key, ShardCount); got != want {
			t.Errorf("ShardFor(%q) = %d, want %d", key, got, want)
		}
	}
}

func TestContentHashExamples(t *testing.T) {
	examples := map[string]string{
		"":                                  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		`{"type":"water","availability":5}`: "ad049c2e08e19df5bc025a3f66021ab09a7ac5ddcbaf63fad6515d3935a5a764",
		`{"label":"Café"}`:                  "d4ae0caadbc69f7abfcb39e11565043c49a493e3245149935d0e59d487e73562",
	}
	for value, want := range examples {
		if got := ContentHash(value); got != want {
			t.Errorf("ContentHash(%q) = %s, want %s", value, got, want)
		}
	}
}

func TestValidKey(t *testing.T) {
	good := []string{
		"request:11111111-1111-4111-8111-111111111111",
		"resource:00000000-0000-0000-0000-000000000001",
	}
	bad := []string{
		"request:11111111-1111-4111-8111-111111111111\n",
		"request:not-a-uuid",
		"order:11111111-1111-4111-8111-111111111111",
		"REQUEST:11111111-1111-4111-8111-111111111111",
		"request:11111111-1111-4111-8111-11111111111G",
		"",
	}
	for _, key := range good {
		if !ValidKey(key) {
			t.Errorf("ValidKey(%q) = false", key)
		}
	}
	for _, key := range bad {
		if ValidKey(key) {
			t.Errorf("ValidKey(%q) = true", key)
		}
	}
}

func TestFormatTimeTruncatesToMilliseconds(t *testing.T) {
	moment := time.Date(2026, 11, 16, 15, 0, 0, 123_999_999, time.FixedZone("IST", 5*3600+1800))
	if got, want := FormatTime(moment), "2026-11-16T09:30:00.123Z"; got != want {
		t.Errorf("FormatTime = %s, want %s", got, want)
	}
	if !ValidTimestamp(Now()) {
		t.Errorf("Now() = %s does not match the pattern", Now())
	}
}

func TestValidTimestamp(t *testing.T) {
	for _, s := range []string{
		"2026-11-16T09:30:00.123Z\n",
		"2026-11-16T09:30:00Z",
		"2026-11-16T09:30:00.123+00:00",
		"٢٠٢٦-11-16T09:30:00.123Z",
	} {
		if ValidTimestamp(s) {
			t.Errorf("ValidTimestamp(%q) = true", s)
		}
	}
}
