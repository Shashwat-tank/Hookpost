// Package apierr defines the client-facing error type shared by every layer.
package apierr

import (
	"errors"
	"fmt"
	"net/http"
)

// Error is a client-facing error with an HTTP status and a stable machine-readable code.
type Error struct {
	Status  int    `json:"-"`
	Type    string `json:"type"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
	Param   string `json:"param,omitempty"`
}

func (e *Error) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

// Invalid is a 400 for a bad parameter.
func Invalid(param, format string, args ...any) *Error {
	return &Error{Status: http.StatusBadRequest, Type: "invalid_request_error", Code: "parameter_invalid", Param: param, Message: fmt.Sprintf(format, args...)}
}

// BadRequest is a 400 for a malformed request.
func BadRequest(format string, args ...any) *Error {
	return &Error{Status: http.StatusBadRequest, Type: "invalid_request_error", Code: "bad_request", Message: fmt.Sprintf(format, args...)}
}

// NotFound is a 404.
func NotFound(what, id string) *Error {
	return &Error{Status: http.StatusNotFound, Type: "invalid_request_error", Code: "resource_missing", Message: fmt.Sprintf("no such %s: %q", what, id)}
}

// Conflict is a 409 for an operation that doesn't fit the resource's state.
func Conflict(code, format string, args ...any) *Error {
	return &Error{Status: http.StatusConflict, Type: "invalid_request_error", Code: code, Message: fmt.Sprintf(format, args...)}
}

// As extracts an *Error from err, if there is one.
func As(err error) (*Error, bool) {
	var e *Error
	ok := errors.As(err, &e)
	return e, ok
}
