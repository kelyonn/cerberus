package wire

import (
	"encoding/json"
	"fmt"

	grpcencoding "google.golang.org/grpc/encoding"
)

// CodecName is the gRPC content-subtype both ends select.
const CodecName = "cerberus"

type codec struct{}

func (codec) Name() string { return CodecName }

// Marshal uses a message's own binary form when it has one (Raft peer traffic,
// where entries are raw bytes) and JSON otherwise (the small client API, where
// being able to read a request in a packet dump is worth more than bytes).
func (codec) Marshal(v any) ([]byte, error) {
	if m, ok := v.(interface{ MarshalBinary() ([]byte, error) }); ok {
		return m.MarshalBinary()
	}
	return json.Marshal(v)
}

func (codec) Unmarshal(data []byte, v any) error {
	if m, ok := v.(interface{ UnmarshalBinary([]byte) error }); ok {
		return m.UnmarshalBinary(data)
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("wire: decoding %T: %w", v, err)
	}
	return nil
}

func init() { grpcencoding.RegisterCodec(codec{}) }
