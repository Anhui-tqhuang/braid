package braid

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/Anhui-tqhuang/eddy"
)

// Result is what a driver reports about the thing it manages. braid stores
// both parts and hands them back, but never looks inside them.
type Result struct {
	// Status is what the driver wants callers to see, such as progress or
	// the provider's own state.
	Status json.RawMessage `json:"status,omitempty"`
	// Outputs are values other drivers need, such as an identifier or an
	// address. A node's outputs reach the drivers of the elements that
	// reference it and of the edges that join it, as Inputs, and those
	// elements are ensured again when the outputs change.
	Outputs json.RawMessage `json:"outputs,omitempty"`
}

// Input is a node an element references, as its driver sees it.
type Input struct {
	Key     NodeKey
	Outputs json.RawMessage
}

// NodeRequest is what a NodeDriver is asked to act on.
type NodeRequest struct {
	// Instance is the instance the node belongs to; empty for a shared node.
	Instance string
	Key      NodeKey
	Spec     json.RawMessage
	// Last is what the driver returned the last time it succeeded.
	Last Result
	// Inputs are the nodes this node references, by role (see Ref), with
	// their outputs. Shared nodes have none.
	Inputs map[string]Input
}

// EdgeRequest is what an EdgeDriver is asked to act on.
type EdgeRequest struct {
	Instance string
	Kind     string
	From, To NodeKey
	Spec     json.RawMessage
	// Inputs are the edge's two nodes, as Inputs[RoleFrom] and
	// Inputs[RoleTo], and the nodes it references by role (see Ref), with
	// their outputs.
	Inputs map[string]Input
	Last   Result
}

// NodeDriver makes one kind of node real. Every method must be idempotent:
// a call may be repeated after a crash or a lost reply.
type NodeDriver interface {
	// Ensure creates the node, or updates it to match Spec.
	Ensure(ctx context.Context, r NodeRequest) (Result, error)
	// Read reports the node's current state, to notice drift. It returns
	// ErrGone when the node no longer exists, and braid ensures it again.
	Read(ctx context.Context, r NodeRequest) (Result, error)
	// Delete removes the node. Deleting a node that is already gone is not
	// an error.
	Delete(ctx context.Context, r NodeRequest) error
}

// EdgeDriver makes one kind of edge real, such as an attachment or a grant
// between two nodes. Both methods must be idempotent.
type EdgeDriver interface {
	// Ensure creates the edge, or updates it to match Spec.
	Ensure(ctx context.Context, r EdgeRequest) (Result, error)
	// Remove takes the edge away. Removing an edge that is already gone is
	// not an error.
	Remove(ctx context.Context, r EdgeRequest) error
}

// ErrGone is returned by NodeDriver.Read for a node that no longer exists.
var ErrGone = errors.New("braid: node is gone")

// Pending tells braid that the driver has started the work but it is not
// finished: the element is checked again after the given delay, which does
// not count as a failure. A driver may return a Result with it, whose
// Status is saved as progress.
func Pending(after time.Duration) error { return eddy.Retry(after) }

// Permanent marks a driver error as one that retrying cannot fix: the
// element is marked failed and the instance degraded until the next Apply.
func Permanent(err error) error { return eddy.Permanent(err) }
