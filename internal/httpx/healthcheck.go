package httpx

import (
	"context"
	"net/http"
	"time"
)

// HealthCheck GETs url and returns a process exit code: 0 for a 200, else 1.
// The runtime images have no shell, curl or Python, so each binary checks
// itself for Docker's HEALTHCHECK.
func HealthCheck(url string) int {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 1
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 1
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}
