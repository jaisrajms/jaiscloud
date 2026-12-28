package lambdaruntime

import "fmt"

// RuntimeError is a startup failure that carries the runtime-visible error
// type, a human-readable diagnostic message and the environment's final logs.
type RuntimeError struct {
	ErrorType string
	Message   string
	Logs      []byte
}

func (e *RuntimeError) Error() string {
	if len(e.Logs) == 0 {
		return e.ErrorType + ": " + e.Message
	}
	return fmt.Sprintf("%s: %s; logs: %s", e.ErrorType, e.Message, e.Logs)
}
