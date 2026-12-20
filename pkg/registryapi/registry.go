// Package registryapi defines the CBOR message convention for the node-local
// registry system actor.
package registryapi

import "pneumo/pkg/wire"

type LookupNameRequest struct {
	Name    string        `cbor:"name"`
	ReplyTo *wire.Address `cbor:"reply_to,omitempty"`
}

func (r *LookupNameRequest) GetName() string {
	if r == nil {
		return ""
	}
	return r.Name
}

type LookupNameResponse struct {
	Found bool   `cbor:"found"`
	Realm uint64 `cbor:"realm,omitempty"`
	Node  uint64 `cbor:"node,omitempty"`
	Actor uint64 `cbor:"actor,omitempty"`
}

func (r *LookupNameResponse) GetFound() bool {
	if r == nil {
		return false
	}
	return r.Found
}
func (r *LookupNameResponse) GetRealm() uint64 {
	if r == nil {
		return 0
	}
	return r.Realm
}
func (r *LookupNameResponse) GetNode() uint64 {
	if r == nil {
		return 0
	}
	return r.Node
}
func (r *LookupNameResponse) GetActor() uint64 {
	if r == nil {
		return 0
	}
	return r.Actor
}
