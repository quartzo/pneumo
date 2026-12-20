// Package towerapi defines the self-contained CBOR payloads used by the
// node-local Tower actor and its clients/observers.
package towerapi

import "pneumo/pkg/wire"

// TowerRequest is the convention used for Tower control messages: op selects
// the operation ("get_tree", "watch", "unwatch") and the remaining fields
// carry the reply/observer address and correlation id.
type TowerRequest struct {
	Op            string        `cbor:"op"`
	ReplyTo       *wire.Address `cbor:"reply_to,omitempty"`
	Observer      *wire.Address `cbor:"observer,omitempty"`
	CorrelationId string        `cbor:"correlation_id,omitempty"`
}

func (r *TowerRequest) GetOp() string {
	if r == nil {
		return ""
	}
	return r.Op
}
func (r *TowerRequest) GetReplyTo() *wire.Address {
	if r == nil {
		return nil
	}
	return r.ReplyTo
}
func (r *TowerRequest) GetObserver() *wire.Address {
	if r == nil {
		return nil
	}
	return r.Observer
}
func (r *TowerRequest) GetCorrelationId() string {
	if r == nil {
		return ""
	}
	return r.CorrelationId
}

type GetTreeResponse struct {
	CorrelationId string       `cbor:"correlation_id,omitempty"`
	NodeId        string       `cbor:"node_id"`
	Actors        []*ActorNode `cbor:"actors,omitempty"`
}

func (r *GetTreeResponse) GetCorrelationId() string {
	if r == nil {
		return ""
	}
	return r.CorrelationId
}
func (r *GetTreeResponse) GetNodeId() string {
	if r == nil {
		return ""
	}
	return r.NodeId
}
func (r *GetTreeResponse) GetActors() []*ActorNode {
	if r == nil {
		return nil
	}
	return r.Actors
}

type ActorNode struct {
	ApplicationId  string `cbor:"application_id"`
	ActorId        uint64 `cbor:"actor_id"`
	ActorName      string `cbor:"actor_name"`
	ActorType      string `cbor:"actor_type"`
	NodeId         string `cbor:"node_id"`
	NodeInstanceId uint64 `cbor:"node_instance_id"`
	RealmId        uint64 `cbor:"realm_id"`
	State          string `cbor:"state"`
	MailboxDepth   uint64 `cbor:"mailbox_depth"`
	Restarts       uint64 `cbor:"restarts"`
	SupervisorId   string `cbor:"supervisor_id"`
}

func (a *ActorNode) GetApplicationId() string {
	if a == nil {
		return ""
	}
	return a.ApplicationId
}
func (a *ActorNode) GetActorId() uint64 {
	if a == nil {
		return 0
	}
	return a.ActorId
}
func (a *ActorNode) GetActorName() string {
	if a == nil {
		return ""
	}
	return a.ActorName
}
func (a *ActorNode) GetActorType() string {
	if a == nil {
		return ""
	}
	return a.ActorType
}
func (a *ActorNode) GetNodeId() string {
	if a == nil {
		return ""
	}
	return a.NodeId
}
func (a *ActorNode) GetNodeInstanceId() uint64 {
	if a == nil {
		return 0
	}
	return a.NodeInstanceId
}
func (a *ActorNode) GetRealmId() uint64 {
	if a == nil {
		return 0
	}
	return a.RealmId
}
func (a *ActorNode) GetState() string {
	if a == nil {
		return ""
	}
	return a.State
}
func (a *ActorNode) GetMailboxDepth() uint64 {
	if a == nil {
		return 0
	}
	return a.MailboxDepth
}
func (a *ActorNode) GetRestarts() uint64 {
	if a == nil {
		return 0
	}
	return a.Restarts
}
func (a *ActorNode) GetSupervisorId() string {
	if a == nil {
		return ""
	}
	return a.SupervisorId
}

type ActorStarted struct {
	ApplicationId  string `cbor:"application_id"`
	ActorId        uint64 `cbor:"actor_id"`
	ActorName      string `cbor:"actor_name"`
	ActorType      string `cbor:"actor_type"`
	NodeId         string `cbor:"node_id"`
	NodeInstanceId uint64 `cbor:"node_instance_id"`
	RealmId        uint64 `cbor:"realm_id"`
}

func (a *ActorStarted) GetApplicationId() string {
	if a == nil {
		return ""
	}
	return a.ApplicationId
}
func (a *ActorStarted) GetActorId() uint64 {
	if a == nil {
		return 0
	}
	return a.ActorId
}
func (a *ActorStarted) GetActorName() string {
	if a == nil {
		return ""
	}
	return a.ActorName
}
func (a *ActorStarted) GetActorType() string {
	if a == nil {
		return ""
	}
	return a.ActorType
}
func (a *ActorStarted) GetNodeId() string {
	if a == nil {
		return ""
	}
	return a.NodeId
}
func (a *ActorStarted) GetNodeInstanceId() uint64 {
	if a == nil {
		return 0
	}
	return a.NodeInstanceId
}
func (a *ActorStarted) GetRealmId() uint64 {
	if a == nil {
		return 0
	}
	return a.RealmId
}

type ActorDownEvent struct {
	ApplicationId  string `cbor:"application_id"`
	ActorId        uint64 `cbor:"actor_id"`
	ActorName      string `cbor:"actor_name"`
	ActorType      string `cbor:"actor_type"`
	NodeId         string `cbor:"node_id"`
	NodeInstanceId uint64 `cbor:"node_instance_id"`
	Reason         string `cbor:"reason"`
	RealmId        uint64 `cbor:"realm_id"`
}

func (a *ActorDownEvent) GetApplicationId() string {
	if a == nil {
		return ""
	}
	return a.ApplicationId
}
func (a *ActorDownEvent) GetActorId() uint64 {
	if a == nil {
		return 0
	}
	return a.ActorId
}
func (a *ActorDownEvent) GetActorName() string {
	if a == nil {
		return ""
	}
	return a.ActorName
}
func (a *ActorDownEvent) GetActorType() string {
	if a == nil {
		return ""
	}
	return a.ActorType
}
func (a *ActorDownEvent) GetNodeId() string {
	if a == nil {
		return ""
	}
	return a.NodeId
}
func (a *ActorDownEvent) GetNodeInstanceId() uint64 {
	if a == nil {
		return 0
	}
	return a.NodeInstanceId
}
func (a *ActorDownEvent) GetReason() string {
	if a == nil {
		return ""
	}
	return a.Reason
}
func (a *ActorDownEvent) GetRealmId() uint64 {
	if a == nil {
		return 0
	}
	return a.RealmId
}

type TransportMode struct {
	NodeId string `cbor:"node_id"`
	Mode   string `cbor:"mode"`
}

func (t *TransportMode) GetNodeId() string {
	if t == nil {
		return ""
	}
	return t.NodeId
}
func (t *TransportMode) GetMode() string {
	if t == nil {
		return ""
	}
	return t.Mode
}

type TowerEvent struct {
	ActorStarted  *ActorStarted   `cbor:"actor_started,omitempty"`
	ActorDown     *ActorDownEvent `cbor:"actor_down,omitempty"`
	TransportMode *TransportMode  `cbor:"transport_mode,omitempty"`
}

func (e *TowerEvent) GetActorStarted() *ActorStarted {
	if e == nil {
		return nil
	}
	return e.ActorStarted
}
func (e *TowerEvent) GetActorDown() *ActorDownEvent {
	if e == nil {
		return nil
	}
	return e.ActorDown
}
func (e *TowerEvent) GetTransportMode() *TransportMode {
	if e == nil {
		return nil
	}
	return e.TransportMode
}
