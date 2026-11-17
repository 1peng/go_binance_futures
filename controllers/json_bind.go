package controllers

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
)

// bindJSONFlexible decodes the request body into target and coerces numeric or
// boolean JSON values into strings for the given keys.
//
// The web UI sends profit/loss/usdt as numbers while the model stores them as
// strings. A plain BindJSON failed on those fields and the error was ignored,
// so the handler wrote the old values back, answered 200 and the UI showed a
// value that disappeared on the next refresh.
func bindJSONFlexible(body []byte, target interface{}, numericToStringKeys []string) error {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var payload map[string]json.RawMessage
	if err := decoder.Decode(&payload); err != nil {
		return err
	}
	if decoder.More() {
		return errors.New("request body must contain a single JSON object")
	}
	for _, key := range numericToStringKeys {
		raw, ok := payload[key]
		if !ok {
			continue
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			continue
		}
		switch first := trimmed[0]; {
		case first == '"':
			// Already a JSON string, keep as is.
		case first == '-' || (first >= '0' && first <= '9') || first == 't' || first == 'f':
			payload[key] = json.RawMessage(strconv.Quote(string(trimmed)))
		}
	}
	normalized, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return json.Unmarshal(normalized, target)
}
