package httpx

import (
	"net/http"
	"sort"
	"strings"
)

// Router matches a fixed set of routes. A pattern's segments are literals or
// one `{name}` wildcard that matches a single non-empty segment of the
// decoded path, so `%2F` inside a key splits it and finds no route, as it
// does in Flask. Unknown routes are 404 and wrong methods 405, both in the
// contract's JSON error shape. HEAD is served by a route's GET handler and
// OPTIONS lists the allowed methods.
type Router struct {
	routes []*route
}

type route struct {
	pattern  string
	segments []string
	handlers map[string]http.HandlerFunc
}

// Handle registers h for method and pattern, such as "PUT /internal/data/{key}".
func (rt *Router) Handle(method, pattern string, h http.HandlerFunc) {
	segments := strings.Split(strings.TrimPrefix(pattern, "/"), "/")
	for _, r := range rt.routes {
		if equalSegments(r.segments, segments) {
			r.handlers[method] = h
			return
		}
	}
	rt.routes = append(rt.routes, &route{pattern: pattern, segments: segments, handlers: map[string]http.HandlerFunc{method: h}})
}

func equalSegments(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (rt *Router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
	for _, route := range rt.routes {
		values, ok := route.match(parts)
		if !ok {
			continue
		}
		r.Pattern = route.pattern
		for name, value := range values {
			r.SetPathValue(name, value)
		}
		h := route.handlers[r.Method]
		if h == nil && r.Method == http.MethodHead {
			h = route.handlers[http.MethodGet]
		}
		if h != nil {
			h(w, r)
			return
		}
		allow := route.allowed()
		w.Header().Set("Allow", strings.Join(allow, ", "))
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}
		WriteError(w, NewError(http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED",
			"%s is not allowed on %s", r.Method, r.URL.Path))
		return
	}
	WriteError(w, NotFound("no route for %s %s", r.Method, r.URL.Path))
}

func (r *route) match(parts []string) (map[string]string, bool) {
	if len(parts) != len(r.segments) {
		return nil, false
	}
	var values map[string]string
	for i, seg := range r.segments {
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			if parts[i] == "" {
				return nil, false
			}
			if values == nil {
				values = map[string]string{}
			}
			values[seg[1:len(seg)-1]] = parts[i]
			continue
		}
		if parts[i] != seg {
			return nil, false
		}
	}
	return values, true
}

func (r *route) allowed() []string {
	methods := []string{http.MethodOptions}
	for m := range r.handlers {
		methods = append(methods, m)
	}
	if _, ok := r.handlers[http.MethodGet]; ok {
		methods = append(methods, http.MethodHead)
	}
	sort.Strings(methods)
	return methods
}
