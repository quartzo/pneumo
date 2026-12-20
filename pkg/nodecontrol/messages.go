// Package nodecontrol defines the CBOR message conventions for the realm Tower
// controller. Each operation has its own payload shape with an "op" convention
// field; reply_to is a compact CBOR array [realm, node, actor].
package nodecontrol

import "pneumo/pkg/wire"

const (
	OpStart   = "start"
	OpStop    = "stop"
	OpEnable  = "enable"
	OpDisable = "disable"
	OpList    = "list"
)

type StartNode struct {
	Op         string            `cbor:"op"`
	NodeId     string            `cbor:"node_id,omitempty"`
	ConfigToml string            `cbor:"config_toml,omitempty"`
	WorkDir    string            `cbor:"work_dir,omitempty"`
	Env        map[string]string `cbor:"env,omitempty"`
	User       string            `cbor:"user,omitempty"`
	Group      string            `cbor:"group,omitempty"`
	ReplyTo    *wire.Address     `cbor:"reply_to,omitempty"`
}

func NewStartNode(reply *wire.Address) *StartNode {
	return &StartNode{Op: OpStart, ReplyTo: reply}
}

type StopNode struct {
	Op      string        `cbor:"op"`
	NodeId  string        `cbor:"node_id"`
	ReplyTo *wire.Address `cbor:"reply_to,omitempty"`
}

func NewStopNode(nodeID string, reply *wire.Address) *StopNode {
	return &StopNode{Op: OpStop, NodeId: nodeID, ReplyTo: reply}
}

type EnableNode struct {
	Op           string            `cbor:"op"`
	NodeId       string            `cbor:"node_id,omitempty"`
	ConfigToml   string            `cbor:"config_toml,omitempty"`
	StartNow     bool              `cbor:"start_now,omitempty"`
	Restart      string            `cbor:"restart,omitempty"`
	MaxRestarts  int32             `cbor:"max_restarts,omitempty"`
	WindowMs     int64             `cbor:"window_ms,omitempty"`
	BackoffMs    int64             `cbor:"backoff_ms,omitempty"`
	MaxBackoffMs int64             `cbor:"max_backoff_ms,omitempty"`
	WorkDir      string            `cbor:"work_dir,omitempty"`
	Env          map[string]string `cbor:"env,omitempty"`
	User         string            `cbor:"user,omitempty"`
	Group        string            `cbor:"group,omitempty"`
	ReplyTo      *wire.Address     `cbor:"reply_to,omitempty"`
}

func NewEnableNode(reply *wire.Address) *EnableNode {
	return &EnableNode{Op: OpEnable, ReplyTo: reply}
}

type DisableNode struct {
	Op      string        `cbor:"op"`
	NodeId  string        `cbor:"node_id"`
	StopNow bool          `cbor:"stop_now,omitempty"`
	ReplyTo *wire.Address `cbor:"reply_to,omitempty"`
}

func NewDisableNode(nodeID string, stopNow bool, reply *wire.Address) *DisableNode {
	return &DisableNode{Op: OpDisable, NodeId: nodeID, StopNow: stopNow, ReplyTo: reply}
}

type ListNodes struct {
	Op      string        `cbor:"op"`
	ReplyTo *wire.Address `cbor:"reply_to,omitempty"`
}

func NewListNodes(reply *wire.Address) *ListNodes {
	return &ListNodes{Op: OpList, ReplyTo: reply}
}

type StartNodeResponse struct {
	Ok           bool   `cbor:"ok"`
	NodeId       string `cbor:"node_id,omitempty"`
	NodeInstance uint64 `cbor:"node_instance,omitempty"`
	Error        string `cbor:"error,omitempty"`
}

func (r *StartNodeResponse) GetOk() bool {
	if r == nil {
		return false
	}
	return r.Ok
}
func (r *StartNodeResponse) GetNodeId() string {
	if r == nil {
		return ""
	}
	return r.NodeId
}
func (r *StartNodeResponse) GetNodeInstance() uint64 {
	if r == nil {
		return 0
	}
	return r.NodeInstance
}
func (r *StartNodeResponse) GetError() string {
	if r == nil {
		return ""
	}
	return r.Error
}

type StopNodeResponse struct {
	Ok    bool   `cbor:"ok"`
	Error string `cbor:"error,omitempty"`
}

func (r *StopNodeResponse) GetOk() bool {
	if r == nil {
		return false
	}
	return r.Ok
}
func (r *StopNodeResponse) GetError() string {
	if r == nil {
		return ""
	}
	return r.Error
}

type PolicyResponse struct {
	Ok      bool   `cbor:"ok"`
	NodeId  string `cbor:"node_id,omitempty"`
	Enabled bool   `cbor:"enabled,omitempty"`
	Error   string `cbor:"error,omitempty"`
}

func (r *PolicyResponse) GetOk() bool {
	if r == nil {
		return false
	}
	return r.Ok
}
func (r *PolicyResponse) GetNodeId() string {
	if r == nil {
		return ""
	}
	return r.NodeId
}
func (r *PolicyResponse) GetEnabled() bool {
	if r == nil {
		return false
	}
	return r.Enabled
}
func (r *PolicyResponse) GetError() string {
	if r == nil {
		return ""
	}
	return r.Error
}

type NodeStatus struct {
	NodeId              string `cbor:"node_id"`
	NodeInstance        uint64 `cbor:"node_instance"`
	AutoStart           bool   `cbor:"auto_start"`
	Running             bool   `cbor:"running"`
	State               string `cbor:"state"`
	Restart             string `cbor:"restart"`
	MaxRestarts         int32  `cbor:"max_restarts"`
	ConsecutiveFailures uint32 `cbor:"consecutive_failures"`
	Restarts            uint32 `cbor:"restarts"`
	NextRestartInMs     int64  `cbor:"next_restart_in_ms"`
}

func (s *NodeStatus) GetNodeId() string {
	if s == nil {
		return ""
	}
	return s.NodeId
}
func (s *NodeStatus) GetNodeInstance() uint64 {
	if s == nil {
		return 0
	}
	return s.NodeInstance
}
func (s *NodeStatus) GetAutoStart() bool {
	if s == nil {
		return false
	}
	return s.AutoStart
}
func (s *NodeStatus) GetRunning() bool {
	if s == nil {
		return false
	}
	return s.Running
}
func (s *NodeStatus) GetState() string {
	if s == nil {
		return ""
	}
	return s.State
}
func (s *NodeStatus) GetRestart() string {
	if s == nil {
		return ""
	}
	return s.Restart
}
func (s *NodeStatus) GetMaxRestarts() int32 {
	if s == nil {
		return 0
	}
	return s.MaxRestarts
}
func (s *NodeStatus) GetConsecutiveFailures() uint32 {
	if s == nil {
		return 0
	}
	return s.ConsecutiveFailures
}
func (s *NodeStatus) GetRestarts() uint32 {
	if s == nil {
		return 0
	}
	return s.Restarts
}
func (s *NodeStatus) GetNextRestartInMs() int64 {
	if s == nil {
		return 0
	}
	return s.NextRestartInMs
}

type ListNodeStatusesResponse struct {
	Nodes []*NodeStatus `cbor:"nodes,omitempty"`
}

func (r *ListNodeStatusesResponse) GetNodes() []*NodeStatus {
	if r == nil {
		return nil
	}
	return r.Nodes
}

// DecodeRequest decodes a CBOR controller request (wire.Raw) by its "op"
// convention field into the concrete operation struct. Non-raw values are
// returned as-is so local tests can deliver typed values directly.
func DecodeRequest(payload any) (any, error) {
	raw, ok := payload.(wire.Raw)
	if !ok {
		return payload, nil
	}
	var head struct {
		Op string `cbor:"op"`
	}
	if err := wire.Unmarshal(raw, &head); err != nil {
		return nil, err
	}
	switch head.Op {
	case OpStart:
		var req StartNode
		if err := wire.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		return &req, nil
	case OpStop:
		var req StopNode
		if err := wire.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		return &req, nil
	case OpEnable:
		var req EnableNode
		if err := wire.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		return &req, nil
	case OpDisable:
		var req DisableNode
		if err := wire.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		return &req, nil
	case OpList:
		var req ListNodes
		if err := wire.Unmarshal(raw, &req); err != nil {
			return nil, err
		}
		return &req, nil
	default:
		return nil, nil
	}
}
