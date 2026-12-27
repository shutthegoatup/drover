// Package invalid makes the errors that report drover.ErrInvalid.
package invalid

import (
	"fmt"

	"github.com/shutthegoatup/drover"
)

// invalidError keeps its cause's message and adds ErrInvalid to its chain.
type invalidError struct{ err error }

func (e invalidError) Error() string   { return e.err.Error() }
func (e invalidError) Unwrap() []error { return []error{drover.ErrInvalid, e.err} }

// Errorf is fmt.Errorf with ErrInvalid in the error's chain.
func Errorf(format string, args ...any) error {
	return Wrap(fmt.Errorf(format, args...))
}

// Wrap adds ErrInvalid to err's chain and leaves its message as it is.
func Wrap(err error) error { return invalidError{err} }
