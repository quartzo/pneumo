// Package wire defines the binary frame and CBOR payload codec used between
// nodes. A frame is an 8-byte big-endian target actor id followed by one CBOR
// payload item. Local intra-node delivery never uses this package.
package wire

import (
	"encoding/binary"
	"fmt"
	"reflect"

	"github.com/fxamacker/cbor/v2"
)

const ActorHeaderSize = 8

// Address is the compact actor mailbox address carried inside CBOR payloads
// when a protocol needs to identify a sender/reply/observer mailbox. On the
// wire it is a 3-element CBOR array [realm, node, actor].
type Address struct {
	Realm uint64
	Node  uint64
	Actor uint64
}

func (a Address) MarshalCBOR() ([]byte, error) {
	return cbor.Marshal([3]uint64{a.Realm, a.Node, a.Actor})
}

func (a *Address) UnmarshalCBOR(data []byte) error {
	var v [3]uint64
	if err := cbor.Unmarshal(data, &v); err != nil {
		return err
	}
	a.Realm, a.Node, a.Actor = v[0], v[1], v[2]
	return nil
}

var decodeMode = func() cbor.DecMode {
	mode, err := cbor.DecOptions{DefaultMapType: reflect.TypeOf(map[string]any{})}.DecMode()
	if err != nil {
		panic(err)
	}
	return mode
}()

// Raw is an encoded CBOR payload received from a remote node. Local deliveries
// carry native Go values instead.
type Raw []byte

func Marshal(value any) ([]byte, error) {
	return cbor.Marshal(value)
}

func Unmarshal(data []byte, out any) error {
	return decodeMode.Unmarshal(data, out)
}

func DecodeAny(data []byte) (any, error) {
	var value any
	if err := decodeMode.Unmarshal(data, &value); err != nil {
		return nil, err
	}
	return value, nil
}

// PackFrame prefixes an already encoded CBOR payload with the target actor id.
func PackFrame(actor uint64, payload []byte) ([]byte, error) {
	if actor == 0 {
		return nil, fmt.Errorf("wire: target actor is zero")
	}
	if len(payload) == 0 {
		return nil, fmt.Errorf("wire: empty CBOR payload")
	}
	frame := make([]byte, ActorHeaderSize+len(payload))
	binary.BigEndian.PutUint64(frame[:ActorHeaderSize], actor)
	copy(frame[ActorHeaderSize:], payload)
	return frame, nil
}

// UnpackFrame extracts the target actor id and raw CBOR payload from a frame.
func UnpackFrame(frame []byte) (actor uint64, payload []byte, err error) {
	if len(frame) <= ActorHeaderSize {
		return 0, nil, fmt.Errorf("wire: short frame %d bytes", len(frame))
	}
	actor = binary.BigEndian.Uint64(frame[:ActorHeaderSize])
	if actor == 0 {
		return 0, nil, fmt.Errorf("wire: target actor is zero")
	}
	return actor, frame[ActorHeaderSize:], nil
}

// DecodePayload decodes a remote wire.Raw payload into T, or returns a native
// local payload directly when it already has type T.
func DecodePayload[T any](payload any) (T, error) {
	var zero T
	switch p := payload.(type) {
	case T:
		return p, nil
	case Raw:
		tType := reflect.TypeOf((*T)(nil)).Elem()
		if tType.Kind() == reflect.Pointer {
			out := reflect.New(tType.Elem()).Interface()
			if err := decodeMode.Unmarshal(p, out); err != nil {
				return zero, err
			}
			return out.(T), nil
		}
		var out T
		if err := decodeMode.Unmarshal(p, &out); err != nil {
			return zero, err
		}
		return out, nil
	default:
		return zero, fmt.Errorf("wire: cannot decode payload %T as %T", payload, zero)
	}
}
