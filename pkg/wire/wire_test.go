package wire

import (
	"encoding/binary"
	"testing"
)

func TestFrameAndCBORPayload(t *testing.T) {
	payload, err := Marshal(map[string]any{"op": "ping", "count": 3})
	if err != nil {
		t.Fatal(err)
	}
	frame, err := PackFrame(42, payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(frame) < ActorHeaderSize || binary.BigEndian.Uint64(frame[:ActorHeaderSize]) != 42 {
		t.Fatalf("frame header = %x", frame[:ActorHeaderSize])
	}
	actor, raw, err := UnpackFrame(frame)
	if err != nil || actor != 42 {
		t.Fatalf("UnpackFrame = %d, %v", actor, err)
	}
	doc, err := DecodeAny(raw)
	if err != nil {
		t.Fatal(err)
	}
	m, ok := doc.(map[string]any)
	if !ok || m["op"] != "ping" {
		t.Fatalf("decoded payload = %#v", doc)
	}
	if _, err := PackFrame(0, payload); err == nil {
		t.Fatal("accepted zero actor")
	}
	if _, _, err := UnpackFrame([]byte{1, 2, 3}); err == nil {
		t.Fatal("accepted short frame")
	}
}

func TestAddressEncodesAsCBORArray(t *testing.T) {
	addr := Address{Realm: 7, Node: 1042, Actor: 55}
	raw, err := Marshal(addr)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := DecodeAny(raw)
	if err != nil {
		t.Fatal(err)
	}
	arr, ok := doc.([]any)
	if !ok || len(arr) != 3 || arr[0] != uint64(7) || arr[1] != uint64(1042) || arr[2] != uint64(55) {
		t.Fatalf("address wire value = %#v", doc)
	}
	var got Address
	if err := Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got != addr {
		t.Fatalf("decoded address = %+v, want %+v", got, addr)
	}
}

func TestDecodePayloadLocalAndRemote(t *testing.T) {
	type msg struct {
		Op string `cbor:"op"`
	}
	local, err := DecodePayload[msg](msg{Op: "local"})
	if err != nil || local.Op != "local" {
		t.Fatalf("local decode = %+v, %v", local, err)
	}
	raw, err := Marshal(&msg{Op: "remote"})
	if err != nil {
		t.Fatal(err)
	}
	remote, err := DecodePayload[*msg](Raw(raw))
	if err != nil || remote.Op != "remote" {
		t.Fatalf("remote decode = %+v, %v", remote, err)
	}
}
