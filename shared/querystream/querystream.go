// Package querystream serves request/response query streams: one JSON
// request per frame, answered by one JSON frame.
package querystream

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

// InvalidRequest is the error frame sent for a frame that does not decode.
const InvalidRequest = "Invalid query request."

// Serve answers each request with handle's result. A handle error is sent as
// {"error": message} plus the fields errorFields returns for it (errorFields
// may be nil). Serve returns when the client goes away or sends a malformed
// frame: the decoder cannot resynchronise after one, so only a well-formed
// frame of the wrong shape is answered and skipped.
func Serve[Req any](client plugin.ClientStream, handle func(context.Context, Req) (any, error), errorFields func(error) map[string]any) error {
	dec := json.NewDecoder(client)
	enc := json.NewEncoder(client)
	for {
		var req Req
		if err := dec.Decode(&req); err != nil {
			if client.Context().Err() != nil || errors.Is(err, io.EOF) {
				return nil
			}
			if err := enc.Encode(map[string]any{"error": InvalidRequest}); err != nil {
				return err
			}
			var typeErr *json.UnmarshalTypeError
			if !errors.As(err, &typeErr) {
				return nil
			}
			continue
		}
		result, err := handle(client.Context(), req)
		if err != nil {
			payload := map[string]any{"error": err.Error()}
			if errorFields != nil {
				for k, v := range errorFields(err) {
					payload[k] = v
				}
			}
			result = payload
		}
		if err := enc.Encode(result); err != nil {
			return err
		}
	}
}
