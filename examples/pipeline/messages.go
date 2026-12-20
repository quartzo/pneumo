package pipeline

import "pneumo/pkg/wire"

// Self-contained CBOR payloads for the pipeline actors. Local deliveries carry
// these Go values directly; remote deliveries carry wire.Raw decoded by the
// receiving actor's convention.

type TaskEvent struct {
	Id          string `cbor:"id"`
	Payload     []byte `cbor:"payload"`
	ShouldPanic bool   `cbor:"should_panic"`
}

type TaskResult struct {
	Id       string `cbor:"id"`
	WorkerId string `cbor:"worker_id"`
	Status   string `cbor:"status"`
}

type StatsRequest struct {
	ReplyTo *wire.Address `cbor:"reply_to,omitempty"`
}

type StatsSnapshot struct {
	Received  uint64 `cbor:"received"`
	Completed uint64 `cbor:"completed"`
}

func (s *StatsSnapshot) GetReceived() uint64 {
	if s == nil {
		return 0
	}
	return s.Received
}

func (s *StatsSnapshot) GetCompleted() uint64 {
	if s == nil {
		return 0
	}
	return s.Completed
}
