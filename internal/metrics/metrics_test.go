package metrics

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func scrape(s *Set) string {
	rec := httptest.NewRecorder()
	s.Handler()(rec, httptest.NewRequest("GET", "/metrics", nil))
	return rec.Body.String()
}

func TestAClientCannotCreateSeries(t *testing.T) {
	s := New()
	if text := scrape(s); !strings.Contains(text, "\nemergency_http_server_errors_total 0\n") {
		t.Error("the error counter does not exist before the first error")
	}
	s.ObserveHTTP("GET", "/data", 503, time.Second)
	for i := range 50 {
		s.ObserveHTTP(fmt.Sprintf("VERB%d", i), "", 404, time.Millisecond)
	}
	s.ObserveHTTP("PUT", "/data/{key}", 200, 3*time.Millisecond)
	text := scrape(s)
	if !strings.Contains(text, "\nemergency_http_server_errors_total 1\n") {
		t.Error("the 503 was not counted as an error")
	}
	const count = "emergency_http_request_duration_seconds_count"
	var got []string
	for line := range strings.Lines(text) {
		if strings.HasPrefix(line, count) {
			got = append(got, strings.TrimSpace(strings.TrimPrefix(line, count)))
		}
	}
	want := `{method="GET",route="/data",status="503"} 1 {method="PUT",route="/data/{key}",status="200"} 1 {method="other",route="none",status="404"} 50`
	if strings.Join(got, " ") != want {
		t.Errorf("series:\n%s\nwant\n%s", strings.Join(got, " "), want)
	}
}
