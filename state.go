package braid

import (
	"encoding/json"
	"time"
)

// State is an instance's recorded state: what was asked for, what the
// drivers last reported, and the phase rolled up from it.
type State struct {
	Instance string
	Phase    Phase
	// Generation counts Apply and Delete calls. ObservedGeneration is the
	// generation that was last fully converged (Phase ready).
	Generation, ObservedGeneration int64
	// Version goes up on every change to the instance or its elements. It
	// comes from one sequence for all instances, so it is never reused, even
	// by an instance deleted and created again.
	Version int64
	Nodes   []NodeStatus
	Edges   []EdgeStatus
}

// Caught reports whether the instance is ready at its latest generation.
func (s State) Caught() bool { return s.Phase == PhaseReady && s.ObservedGeneration == s.Generation }

// NodeStatus is one node of an instance.
type NodeStatus struct {
	Key    NodeKey
	Shared bool
	Spec   json.RawMessage
	Refs   map[string]NodeKey
	State  ElementState
	// Removed: no longer desired (or, for a shared node, no longer used by
	// this instance); it stays listed until it is gone.
	Removed   bool
	Result    Result
	Error     string
	UpdatedAt time.Time
}

// EdgeStatus is one edge of an instance.
type EdgeStatus struct {
	Kind      string
	From, To  NodeKey
	Spec      json.RawMessage
	Refs      map[string]NodeKey
	State     ElementState
	Removed   bool
	Result    Result
	Error     string
	UpdatedAt time.Time
}

// Filter selects instances for Snapshot and Watch. Empty fields match
// everything; set fields must all match.
type Filter struct {
	// Instances lists instance ids.
	Instances []string
	// Prefix matches instance ids that start with it, such as a tenant
	// prefix.
	Prefix string
}

func (f Filter) match(id string) bool {
	if f.Prefix != "" && (len(id) < len(f.Prefix) || id[:len(f.Prefix)] != f.Prefix) {
		return false
	}
	if len(f.Instances) == 0 {
		return true
	}
	for _, want := range f.Instances {
		if want == id {
			return true
		}
	}
	return false
}
