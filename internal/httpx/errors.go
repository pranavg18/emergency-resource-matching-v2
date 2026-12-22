// Package httpx is the HTTP plumbing shared by the coordinator and the storage
// node: strict JSON bodies, the contract's error body, a small router that
// answers unknown routes and wrong methods in JSON, request ids, JSON logs,
// and a server and client with the timeouts the contract asks for.
package httpx

import (
	"fmt"
	"net/http"
)

// Error is a response in the contract's error shape:
// {"error": {"code": ..., "message": ..., <extra fields>}}.
type Error struct {
	Status  int
	Code    string
	Message string
	// Extra fields placed beside code and message, such as current_version.
	Extra map[string]any
}

func (e *Error) Error() string { return fmt.Sprintf("%d %s: %s", e.Status, e.Code, e.Message) }

// NewError builds an error response.
func NewError(status int, code, format string, args ...any) *Error {
	return &Error{Status: status, Code: code, Message: fmt.Sprintf(format, args...)}
}

// Invalid is a 400 INVALID_REQUEST.
func Invalid(format string, args ...any) *Error {
	return NewError(http.StatusBadRequest, "INVALID_REQUEST", format, args...)
}

// NotFound is a 404 NOT_FOUND.
func NotFound(format string, args ...any) *Error {
	return NewError(http.StatusNotFound, "NOT_FOUND", format, args...)
}

// Internal is a 500 INTERNAL with a fixed message, so no detail leaks.
func Internal() *Error {
	return NewError(http.StatusInternalServerError, "INTERNAL", "internal error")
}

// WriteError writes e as the contract's error body.
func WriteError(w http.ResponseWriter, e *Error) {
	body := make(map[string]any, len(e.Extra)+2)
	for k, v := range e.Extra {
		body[k] = v
	}
	body["code"] = e.Code
	body["message"] = e.Message
	WriteJSON(w, e.Status, map[string]any{"error": body})
}
