// Package payload encodes what callers store with a job.
package payload

import (
	"encoding/json"
	"errors"
)

// Encode encodes v as JSON, unless it is a json.RawMessage, which it checks.
func Encode(v any) ([]byte, error) {
	if raw, ok := v.(json.RawMessage); ok {
		if raw == nil {
			return []byte("null"), nil
		}
		if !json.Valid(raw) {
			return nil, errors.New("invalid JSON")
		}
		return raw, nil
	}
	return json.Marshal(v)
}
