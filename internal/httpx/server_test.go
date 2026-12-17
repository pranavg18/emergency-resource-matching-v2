package httpx

import (
	"net/http"
	"testing"
	"time"
)

// ingress-nginx reuses upstream connections for up to 60 s.
const ingressUpstreamKeepalive = 60 * time.Second

// Idle timeouts must nest: a server keeps an idle connection open longer than
// any client reuses it, or a request sent just as the server closes the
// connection fails ("connection reset", or a 502 at the Ingress).
func TestKeepAliveTimeoutsNest(t *testing.T) {
	if IdleTimeout <= ingressUpstreamKeepalive {
		t.Errorf("server IdleTimeout %v must exceed ingress-nginx's %v", IdleTimeout, ingressUpstreamKeepalive)
	}
	if ClientIdleTimeout >= IdleTimeout {
		t.Errorf("client IdleConnTimeout %v must be shorter than the server's %v", ClientIdleTimeout, IdleTimeout)
	}
	if got := NewClient().Transport.(*http.Transport).IdleConnTimeout; got != ClientIdleTimeout {
		t.Errorf("NewClient uses IdleConnTimeout %v, want %v", got, ClientIdleTimeout)
	}
}
