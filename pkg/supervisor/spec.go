// Package supervisor implements supervisors as actors. A supervisor has a
// mailbox and loop, owns child specs, monitors its children through the actor
// runtime, applies restart strategies and can itself be a child of another
// supervisor. When its restart intensity is exhausted it terminates and its
// parent receives a MonitorDown.
package supervisor

import (
	"context"
	"time"

	"pneumo/pkg/actor"
)

const (
	StrategyOneForOne  = "one_for_one"
	StrategyRestForOne = "rest_for_one"
	StrategyOneForAll  = "one_for_all"
)

// Spec is the immutable supervision specification of one supervisor.
type Spec struct {
	ID            string
	ApplicationID string // root supervisor ID, inherited by nested supervisors
	Strategy      string
	MaxRestarts   int
	Window        time.Duration
	Children      []*ChildSpec
}

// ChildSpec is either an actor child or a nested supervisor child.
type ChildSpec struct {
	Name       string // well-known actor name or nested supervisor ID
	Order      int
	Actor      *ActorSpec
	Supervisor *Spec
}

// ActorSpec fully describes how to create one actor incarnation.
type ActorSpec struct {
	Name     string
	Type     string
	Index    int
	Params   any
	WaitDeps func(ctx context.Context) error
	Deps     map[string][]actor.Target
	Factory  actor.Factory
}
