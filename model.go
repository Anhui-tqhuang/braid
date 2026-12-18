package braid

import "encoding/json"

// NodeKey names a node: its kind and a name unique within the kind, in its
// instance or, for a shared node, among all shared nodes.
type NodeKey struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

func (k NodeKey) String() string { return k.Kind + "/" + k.Name }

// Node is one desired node.
type Node struct {
	Kind string
	Name string
	Spec json.RawMessage
	// Refs names, by role, the nodes this node references: one for each
	// role its kind declares with Ref, such as {"network": {network net-a}}.
	// Each must be a node of the declared kind in the same Desired.
	Refs map[string]NodeKey
	// Shared puts the node among the shared nodes instead of in the
	// instance. It is created if absent, may be used by several instances,
	// keeps the spec it was created with, and is deleted only after
	// ReleaseShared, once no instance uses it. A shared node cannot have
	// Refs; instance nodes and edges may reference shared nodes.
	Shared bool
}

// Key returns the node's key.
func (n Node) Key() NodeKey { return NodeKey{Kind: n.Kind, Name: n.Name} }

// Edge is one desired edge, from one node of the instance to another. An
// edge is identified by its kind and its two nodes: changing either node is
// removing one edge and adding another. Its two nodes reach its driver as
// Inputs[RoleFrom] and Inputs[RoleTo].
type Edge struct {
	Kind     string
	From, To NodeKey
	Spec     json.RawMessage
	// Refs names, by role, the other nodes the edge references, one for
	// each role its kind declares with Ref.
	Refs map[string]NodeKey
}

// Desired is the whole desired state of one instance.
type Desired struct {
	Nodes []Node
	Edges []Edge
}
