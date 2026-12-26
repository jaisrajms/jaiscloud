package authority

import "fmt"

// Error is a typed protocol error with HTTP status.
type Error struct {
	HTTP               int
	Code               string
	Message            string
	Retryable          bool
	CurrentIncarnation string
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s (HTTP %d): %s", e.Code, e.HTTP, e.Message)
}

func errUnauthorized(msg string) *Error {
	return &Error{HTTP: 401, Code: "VirtualTimeUnauthorized", Message: msg}
}

func errForbidden(code, msg string) *Error {
	return &Error{HTTP: 403, Code: code, Message: msg}
}

func errConflict(code, msg string) *Error {
	return &Error{HTTP: 409, Code: code, Message: msg}
}

func errGone(code, msg string) *Error {
	return &Error{HTTP: 410, Code: code, Message: msg}
}

func errUnprocessable(code, msg string) *Error {
	return &Error{HTTP: 422, Code: code, Message: msg}
}

func errTooMany(code, msg string) *Error {
	return &Error{HTTP: 429, Code: code, Message: msg}
}

func errBadRequest(code, msg string) *Error {
	return &Error{HTTP: 400, Code: code, Message: msg}
}

func errRetryable(code, msg string) *Error {
	return &Error{HTTP: 503, Code: code, Message: msg, Retryable: true}
}
